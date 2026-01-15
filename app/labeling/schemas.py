from pydantic import BaseModel
from typing import Optional, List
from enum import Enum


class LabelState(str, Enum):
    WASHING = "WASHING"
    RINSING = "RINSING"
    SPINNING = "SPINNING"
    FINISHED = "FINISHED"


class CourseType(str, Enum):
    STANDARD = "standard"
    HEAVY = "heavy"


class SessionStatus(str, Enum):
    RECORDING = "recording"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


# Request schemas
class StartSessionRequest(BaseModel):
    machine_id: int
    course_type: Optional[CourseType] = None


class AddLabelRequest(BaseModel):
    session_id: int
    state: LabelState


class EndSessionRequest(BaseModel):
    session_id: int


# Response schemas
class StartSessionResponse(BaseModel):
    session_id: int
    machine_id: int
    course_type: Optional[str]
    start_time: int
    status: str
    message: str


class AddLabelResponse(BaseModel):
    label_id: int
    session_id: int
    state: str
    timestamp: int
    message: str


class EndSessionResponse(BaseModel):
    session_id: int
    end_time: int
    status: str
    message: str


class LabelResponse(BaseModel):
    label_id: int
    state: str
    timestamp: int


class SessionResponse(BaseModel):
    session_id: int
    machine_id: int
    course_type: Optional[str]
    start_time: int
    end_time: Optional[int]
    status: str
    labels: List[LabelResponse]


class SessionListItem(BaseModel):
    session_id: int
    machine_id: int
    course_type: Optional[str]
    start_time: int
    end_time: Optional[int]
    status: str
    label_count: int


class SessionListResponse(BaseModel):
    sessions: List[SessionListItem]
    total: int


class ActiveSessionResponse(BaseModel):
    session_id: Optional[int]
    machine_id: Optional[int]
    course_type: Optional[str]
    start_time: Optional[int]
    status: Optional[str]
    is_active: bool
