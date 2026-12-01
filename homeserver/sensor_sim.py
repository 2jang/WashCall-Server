"""센서 흉내 프로그램 (홈서버 데모용).

실제 서비스에서는 세탁기에 붙인 진동 센서(아두이노)가 상태가 바뀔 때마다 서버의 POST /update 를 호출한다.
홈서버에는 센서가 없으므로, 이 프로그램이 세탁기마다 아래 순서를 반복해서 보낸다.

    대기(FINISHED) → 세탁(WASHING) → 탈수(SPINNING) → 완료(FINISHED) → 대기 ...

- 센서와 같은 방식으로 인증한다. machine_table.secret_key 로 서명한 토큰(JWT)을 요청에 넣는다.
- 한 번에 걸리는 시간은 time_table 의 코스별 평균 시간을 따른다. 그래서 화면의 남은 시간이
  실제처럼 줄어든다.
- 코스는 원래 사용자가 휴대폰에서 고른다(POST /start_course). 여기서는 세탁을 시작한 직후
  machine_table.course_name 을 직접 정해 그 동작을 대신한다.
- 세탁기마다 시작 시각을 다르게 해서, 언제 접속해도 사용 중인 세탁기와 빈 세탁기가 함께 보인다.

환경 변수
    SIM_API_URL            서버 주소 (기본 http://127.0.0.1:8000)
    SIM_IDLE_MIN_MINUTES   완료 뒤 다음 세탁까지 쉬는 최소 시간(분, 기본 4)
    SIM_IDLE_MAX_MINUTES   최대 시간(분, 기본 14)
    SIM_SPEED              시간을 줄여 시험할 때 쓰는 배수(기본 1). 10 이면 10배 빠르게 돈다.
    DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME   서버와 같은 DB
"""
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request

import jwt
import mysql.connector

API = os.getenv("SIM_API_URL", "http://127.0.0.1:8000").rstrip("/")
IDLE_MIN = float(os.getenv("SIM_IDLE_MIN_MINUTES", "4"))
IDLE_MAX = float(os.getenv("SIM_IDLE_MAX_MINUTES", "14"))
SPEED = max(float(os.getenv("SIM_SPEED", "1")), 0.01)

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "127.0.0.1"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER", "root"),
    "password": os.getenv("DB_PASSWORD", ""),
    "database": os.getenv("DB_NAME", "washing_machine_db"),
    "connection_timeout": 10,
}


def log(msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


def query(sql, params=(), fetch=True):
    conn = mysql.connector.connect(**DB_CONFIG)
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute(sql, params)
        if fetch:
            return cur.fetchall()
        conn.commit()
        return None
    finally:
        conn.close()


def load_machines():
    return query(
        "SELECT machine_id, machine_uuid, machine_name, machine_type, secret_key, status "
        "FROM machine_table WHERE secret_key IS NOT NULL AND secret_key <> '' ORDER BY machine_id"
    )


def load_courses():
    rows = query("SELECT course_name, avg_spinning_time, avg_time FROM time_table WHERE avg_time IS NOT NULL")
    return [r for r in rows if r["course_name"] and int(r["avg_time"]) > 0]


def load_magnitudes(machine_uuid):
    """완료 때 보낼 진동 값. 그 세탁기의 지금까지 평균에 가깝게 보내 기준값이 흔들리지 않게 한다."""
    rows = query(
        "SELECT AVG(wash_avg_magnitude) a, AVG(wash_max_magnitude) b, AVG(spin_max_magnitude) c "
        "FROM standard_table WHERE machine_uuid = %s AND wash_avg_magnitude IS NOT NULL",
        (machine_uuid,),
    )
    r = rows[0] if rows else {}
    base = (float(r.get("a") or 0.3), float(r.get("b") or 0.8), float(r.get("c") or 1.5))
    return [round(v * random.uniform(0.95, 1.05), 4) for v in base]


def send_update(machine, status, extra=None):
    """센서가 보내는 것과 같은 요청을 보낸다. 성공하면 True."""
    now = int(time.time())
    token = jwt.encode(
        {"sub": str(machine["machine_id"]), "iat": now, "exp": now + 300},
        machine["secret_key"],
        algorithm="HS256",
    )
    body = {
        "machine_id": machine["machine_id"],
        "secret_key": token,
        "status": status,
        "machine_type": machine["machine_type"] or "washer",
        "timestamp": now,
        "battery": machine["battery"],
    }
    if extra:
        body.update(extra)
    req = urllib.request.Request(
        API + "/update",
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as res:
            return 200 <= res.status < 300
    except urllib.error.HTTPError as e:
        log("서버가 거절함: %s %s (세탁기 %s, 상태 %s)" % (e.code, e.reason, machine["machine_id"], status))
    except Exception as e:  # 연결 실패 등
        log("전송 실패: %s (세탁기 %s, 상태 %s)" % (e, machine["machine_id"], status))
    return False


def minutes(m):
    return m * 60.0 / SPEED


def plan_cycle(machine, courses):
    """다음 세탁 한 번의 코스와 구간 길이(초)를 정한다."""
    course = random.choice(courses)
    total = minutes(int(course["avg_time"])) - random.uniform(5, 50) / SPEED
    spin = minutes(int(course["avg_spinning_time"] or 0))
    is_dryer = (machine["machine_type"] or "").lower() == "dryer"
    if is_dryer or spin <= 0 or spin >= total:
        return course["course_name"], total, 0.0
    return course["course_name"], total - spin, spin


def main():
    while True:
        try:
            machines = load_machines()
            courses = load_courses()
            break
        except Exception as e:
            log("DB 연결을 기다리는 중: %s" % e)
            time.sleep(5)
    if not machines or not courses:
        log("세탁기나 코스 정보가 없어 할 일이 없습니다.")
        time.sleep(3600)
        return 0

    now = time.time()
    state = {}
    for i, m in enumerate(machines):
        m["battery"] = random.randint(70, 100)
        # 이전 실행에서 세탁 중으로 남아 있으면 완료로 정리하고 시작한다.
        if (m["status"] or "").upper() not in ("FINISHED", "OFF"):
            send_update(m, "FINISHED", dict(zip(
                ("wash_avg_magnitude", "wash_max_magnitude", "spin_max_magnitude"), load_magnitudes(m["machine_uuid"]))))
        # 세탁기마다 시작 시각을 벌려 둔다. 첫 번째는 곧바로 시작한다.
        first_start = now + 20 / SPEED + i * minutes(random.uniform(6, 11))
        state[m["machine_id"]] = {"phase": "IDLE", "at": first_start, "wash": 0.0, "spin": 0.0}
    log("센서 흉내 시작: 세탁기 %d대, 코스 %d개, 서버 %s" % (len(machines), len(courses), API))

    while True:
        now = time.time()
        for m in machines:
            s = state[m["machine_id"]]
            if now < s["at"]:
                continue
            if s["phase"] == "IDLE":
                course, wash, spin = plan_cycle(m, courses)
                if send_update(m, "WASHING"):
                    try:
                        query("UPDATE machine_table SET course_name = %s WHERE machine_id = %s",
                              (course, m["machine_id"]), fetch=False)
                    except Exception as e:
                        log("코스 지정 실패: %s" % e)
                    s.update(phase="WASHING", at=now + wash, wash=wash, spin=spin)
                    log("%s: 세탁 시작 (코스 %s, 세탁 %d분, 탈수 %d분)" % (
                        m["machine_name"], course, round(wash * SPEED / 60), round(spin * SPEED / 60)))
                else:
                    s["at"] = now + 30
            elif s["phase"] == "WASHING":
                if s["spin"] > 0:
                    if send_update(m, "SPINNING"):
                        s.update(phase="SPINNING", at=now + s["spin"])
                        log("%s: 탈수 시작" % m["machine_name"])
                    else:
                        s["at"] = now + 30
                else:
                    s["phase"] = "SPINNING"  # 탈수 구간이 없는 기기는 바로 완료로 간다
            elif s["phase"] == "SPINNING":
                extra = dict(zip(("wash_avg_magnitude", "wash_max_magnitude", "spin_max_magnitude"),
                                 load_magnitudes(m["machine_uuid"])))
                if send_update(m, "FINISHED", extra):
                    m["battery"] = max(20, m["battery"] - random.choice((0, 0, 1)))
                    idle = minutes(random.uniform(IDLE_MIN, IDLE_MAX))
                    s.update(phase="IDLE", at=now + idle)
                    log("%s: 완료, %d분 뒤 다음 세탁" % (m["machine_name"], round(idle * SPEED / 60)))
                else:
                    s["at"] = now + 30
        time.sleep(max(1.0 / SPEED, 0.2))


if __name__ == "__main__":
    sys.exit(main())
