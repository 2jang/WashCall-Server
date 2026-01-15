from fastapi import APIRouter, HTTPException
from typing import Optional
import time
import logging

from app.database import get_db_connection
from .schemas import (
    StartSessionRequest,
    StartSessionResponse,
    AddLabelRequest,
    AddLabelResponse,
    EndSessionResponse,
    SessionResponse,
    SessionListResponse,
    SessionListItem,
    LabelResponse,
    LabelState,
    ActiveSessionResponse,
)

router = APIRouter(prefix="/labeling", tags=["labeling"])
logger = logging.getLogger(__name__)


@router.post("/session/start", response_model=StartSessionResponse)
async def start_session(request: StartSessionRequest):
    """
    새 라벨링 세션 시작
    - machine_id: 세탁기 ID
    - course_type: 코스 타입 (standard/heavy, 선택사항)
    """
    try:
        start_time = int(time.time() * 1000)  # Unix timestamp (ms)
        
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # machine_id 유효성 검사
            cursor.execute(
                "SELECT machine_id FROM machine_table WHERE machine_id = %s",
                (request.machine_id,)
            )
            if not cursor.fetchone():
                raise HTTPException(status_code=404, detail=f"machine_id {request.machine_id} not found")
            
            # 이미 recording 중인 세션이 있는지 확인
            cursor.execute(
                "SELECT session_id FROM labeling_session WHERE machine_id = %s AND status = 'recording'",
                (request.machine_id,)
            )
            existing = cursor.fetchone()
            if existing:
                raise HTTPException(
                    status_code=400, 
                    detail=f"machine_id {request.machine_id} already has an active session (session_id: {existing['session_id']})"
                )
            
            # 새 세션 생성
            course_type = request.course_type.value if request.course_type else None
            cursor.execute(
                """
                INSERT INTO labeling_session (machine_id, course_type, start_time, status)
                VALUES (%s, %s, %s, 'recording')
                """,
                (request.machine_id, course_type, start_time)
            )
            conn.commit()
            
            session_id = cursor.lastrowid
            logger.info(f"Labeling session started: session_id={session_id}, machine_id={request.machine_id}")
            
            return StartSessionResponse(
                session_id=session_id,
                machine_id=request.machine_id,
                course_type=course_type,
                start_time=start_time,
                status="recording",
                message="Session started successfully"
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to start session: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to start session: {str(e)}")


@router.post("/label", response_model=AddLabelResponse)
async def add_label(request: AddLabelRequest):
    """
    상태 라벨 추가 (현재 timestamp 자동 기록)
    - session_id: 세션 ID
    - state: 상태 (WASHING/RINSING/SPINNING/FINISHED)
    """
    try:
        timestamp = int(time.time() * 1000)  # Unix timestamp (ms)
        
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # 세션 유효성 검사
            cursor.execute(
                "SELECT session_id, status FROM labeling_session WHERE session_id = %s",
                (request.session_id,)
            )
            session = cursor.fetchone()
            
            if not session:
                raise HTTPException(status_code=404, detail=f"session_id {request.session_id} not found")
            
            if session['status'] != 'recording':
                raise HTTPException(
                    status_code=400, 
                    detail=f"Session is not recording (current status: {session['status']})"
                )
            
            # 라벨 추가
            cursor.execute(
                """
                INSERT INTO labeling_label (session_id, state, timestamp)
                VALUES (%s, %s, %s)
                """,
                (request.session_id, request.state.value, timestamp)
            )
            conn.commit()
            
            label_id = cursor.lastrowid
            logger.info(f"Label added: label_id={label_id}, session_id={request.session_id}, state={request.state.value}")
            
            # FINISHED 라벨이면 자동으로 세션 종료
            if request.state == LabelState.FINISHED:
                cursor.execute(
                    """
                    UPDATE labeling_session 
                    SET end_time = %s, status = 'completed'
                    WHERE session_id = %s
                    """,
                    (timestamp, request.session_id)
                )
                conn.commit()
                logger.info(f"Session auto-completed: session_id={request.session_id}")
            
            return AddLabelResponse(
                label_id=label_id,
                session_id=request.session_id,
                state=request.state.value,
                timestamp=timestamp,
                message="Label added successfully"
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to add label: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to add label: {str(e)}")


@router.post("/session/{session_id}/end", response_model=EndSessionResponse)
async def end_session(session_id: int):
    """
    세션 수동 종료
    """
    try:
        end_time = int(time.time() * 1000)
        
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # 세션 확인
            cursor.execute(
                "SELECT session_id, status FROM labeling_session WHERE session_id = %s",
                (session_id,)
            )
            session = cursor.fetchone()
            
            if not session:
                raise HTTPException(status_code=404, detail=f"session_id {session_id} not found")
            
            if session['status'] != 'recording':
                raise HTTPException(
                    status_code=400, 
                    detail=f"Session is not recording (current status: {session['status']})"
                )
            
            # 세션 종료
            cursor.execute(
                """
                UPDATE labeling_session 
                SET end_time = %s, status = 'completed'
                WHERE session_id = %s
                """,
                (end_time, session_id)
            )
            conn.commit()
            
            logger.info(f"Session ended: session_id={session_id}")
            
            return EndSessionResponse(
                session_id=session_id,
                end_time=end_time,
                status="completed",
                message="Session ended successfully"
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to end session: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to end session: {str(e)}")


@router.delete("/session/{session_id}")
async def cancel_session(session_id: int):
    """
    세션 취소 (recording 상태인 경우만)
    """
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # 세션 확인
            cursor.execute(
                "SELECT session_id, status FROM labeling_session WHERE session_id = %s",
                (session_id,)
            )
            session = cursor.fetchone()
            
            if not session:
                raise HTTPException(status_code=404, detail=f"session_id {session_id} not found")
            
            if session['status'] != 'recording':
                raise HTTPException(
                    status_code=400, 
                    detail=f"Only recording sessions can be cancelled (current status: {session['status']})"
                )
            
            # 세션 취소
            cursor.execute(
                """
                UPDATE labeling_session 
                SET status = 'cancelled'
                WHERE session_id = %s
                """,
                (session_id,)
            )
            conn.commit()
            
            logger.info(f"Session cancelled: session_id={session_id}")
            
            return {"message": "Session cancelled successfully", "session_id": session_id}
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to cancel session: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to cancel session: {str(e)}")


@router.get("/sessions", response_model=SessionListResponse)
async def list_sessions(
    machine_id: Optional[int] = None,
    status: Optional[str] = None,
    limit: int = 50,
    offset: int = 0
):
    """
    전체 세션 목록 조회
    - machine_id: 필터링할 세탁기 ID (선택)
    - status: 필터링할 상태 (recording/completed/cancelled, 선택)
    """
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # 동적 쿼리 생성
            where_clauses = []
            params = []
            
            if machine_id is not None:
                where_clauses.append("ls.machine_id = %s")
                params.append(machine_id)
            
            if status is not None:
                where_clauses.append("ls.status = %s")
                params.append(status)
            
            where_sql = ""
            if where_clauses:
                where_sql = "WHERE " + " AND ".join(where_clauses)
            
            # 총 개수 조회
            count_query = f"""
                SELECT COUNT(*) as total
                FROM labeling_session ls
                {where_sql}
            """
            cursor.execute(count_query, params)
            total = cursor.fetchone()['total']
            
            # 세션 목록 조회 (라벨 개수 포함)
            query = f"""
                SELECT 
                    ls.session_id,
                    ls.machine_id,
                    ls.course_type,
                    ls.start_time,
                    ls.end_time,
                    ls.status,
                    COUNT(ll.label_id) as label_count
                FROM labeling_session ls
                LEFT JOIN labeling_label ll ON ls.session_id = ll.session_id
                {where_sql}
                GROUP BY ls.session_id
                ORDER BY ls.start_time DESC
                LIMIT %s OFFSET %s
            """
            params.extend([limit, offset])
            cursor.execute(query, params)
            
            rows = cursor.fetchall()
            sessions = [
                SessionListItem(
                    session_id=row['session_id'],
                    machine_id=row['machine_id'],
                    course_type=row['course_type'],
                    start_time=row['start_time'],
                    end_time=row['end_time'],
                    status=row['status'],
                    label_count=row['label_count']
                )
                for row in rows
            ]
            
            return SessionListResponse(sessions=sessions, total=total)
    
    except Exception as e:
        logger.error(f"Failed to list sessions: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to list sessions: {str(e)}")


@router.get("/session/{session_id}", response_model=SessionResponse)
async def get_session(session_id: int):
    """
    세션 상세 정보 + 라벨 목록 조회
    """
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            # 세션 정보 조회
            cursor.execute(
                """
                SELECT session_id, machine_id, course_type, start_time, end_time, status
                FROM labeling_session
                WHERE session_id = %s
                """,
                (session_id,)
            )
            session = cursor.fetchone()
            
            if not session:
                raise HTTPException(status_code=404, detail=f"session_id {session_id} not found")
            
            # 라벨 목록 조회
            cursor.execute(
                """
                SELECT label_id, state, timestamp
                FROM labeling_label
                WHERE session_id = %s
                ORDER BY timestamp ASC
                """,
                (session_id,)
            )
            label_rows = cursor.fetchall()
            
            labels = [
                LabelResponse(
                    label_id=row['label_id'],
                    state=row['state'],
                    timestamp=row['timestamp']
                )
                for row in label_rows
            ]
            
            return SessionResponse(
                session_id=session['session_id'],
                machine_id=session['machine_id'],
                course_type=session['course_type'],
                start_time=session['start_time'],
                end_time=session['end_time'],
                status=session['status'],
                labels=labels
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get session: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to get session: {str(e)}")


@router.get("/session/active/{machine_id}", response_model=ActiveSessionResponse)
async def get_active_session(machine_id: int):
    """
    특정 machine_id의 현재 활성(recording) 세션 조회
    """
    try:
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            cursor.execute(
                """
                SELECT session_id, machine_id, course_type, start_time, status
                FROM labeling_session
                WHERE machine_id = %s AND status = 'recording'
                ORDER BY start_time DESC
                LIMIT 1
                """,
                (machine_id,)
            )
            session = cursor.fetchone()
            
            if session:
                return ActiveSessionResponse(
                    session_id=session['session_id'],
                    machine_id=session['machine_id'],
                    course_type=session['course_type'],
                    start_time=session['start_time'],
                    status=session['status'],
                    is_active=True
                )
            else:
                return ActiveSessionResponse(
                    session_id=None,
                    machine_id=None,
                    course_type=None,
                    start_time=None,
                    status=None,
                    is_active=False
                )
    
    except Exception as e:
        logger.error(f"Failed to get active session: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to get active session: {str(e)}")


@router.patch("/session/{session_id}/course")
async def update_session_course(session_id: int, course_type: str):
    """
    세션의 코스 타입 수정
    """
    try:
        if course_type not in ['standard', 'heavy']:
            raise HTTPException(status_code=400, detail="course_type must be 'standard' or 'heavy'")
        
        with get_db_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            
            cursor.execute(
                "SELECT session_id FROM labeling_session WHERE session_id = %s",
                (session_id,)
            )
            if not cursor.fetchone():
                raise HTTPException(status_code=404, detail=f"session_id {session_id} not found")
            
            cursor.execute(
                "UPDATE labeling_session SET course_type = %s WHERE session_id = %s",
                (course_type, session_id)
            )
            conn.commit()
            
            return {"message": "Course type updated", "session_id": session_id, "course_type": course_type}
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to update course type: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to update course type: {str(e)}")
