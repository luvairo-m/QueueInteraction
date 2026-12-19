from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from .csv_check import CsvCheckResult, StoredText, read_csv

CsvText = Annotated[StoredText, Field(min_length=1, max_length=65_536)]


class JobInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    csv: CsvText

    @field_validator("csv")
    @classmethod
    def validate_csv(cls, text: str) -> str:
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
    error: StoredText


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
    error: StoredText


class JobDone(JobCompleted):
    status: Literal["DONE"] = "DONE"


class JobState(Message):
    status: Literal["ACCEPTED", "RESERVED", "PROCESSED", "COMPENSATING", "CANCELLED", "FAILED"]
    error: str | None = None
