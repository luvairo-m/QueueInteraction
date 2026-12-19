from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from .csv_check import CsvCheckResult, read_csv

CsvText = Annotated[str, Field(min_length=1, max_length=65_536)]


class JobInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    csv: CsvText

    @field_validator("csv")
    @classmethod
    def validate_csv(cls, text: str) -> str:
        if "\x00" in text:
            raise ValueError("CSV cannot contain NUL")
        _, rows = read_csv(text)
        for _ in rows:
            pass
        return text


class JobAccepted(BaseModel):
    id: UUID
    status: Literal["ACCEPTED"] = "ACCEPTED"


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    id: UUID


class JobCreated(Message):
    pass


class QuotaReserved(Message):
    csv: CsvText


class JobCompleted(Message):
    result: CsvCheckResult
    completed_at: AwareDatetime = Field(alias="completedAt")


class JobFailed(Message):
    error: str


class ReportReady(Message):
    pass


class ReportPublished(Message):
    pass


class CancellationRequested(Message):
    pass


class ReportInvalidated(Message):
    pass


class JobCancelled(Message):
    pass


class JobRejected(Message):
    error: str


class JobDone(JobCompleted):
    status: Literal["DONE"] = "DONE"


class JobState(Message):
    status: Literal["ACCEPTED", "RESERVED", "PROCESSED", "COMPENSATING", "CANCELLED", "FAILED"]
    error: str | None = None
