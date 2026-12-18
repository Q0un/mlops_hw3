from typing import Literal
from pydantic import BaseModel, ConfigDict, Field

from .settings import ID

ServiceID = Literal["upload", "auth", "search"]


class Schema(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Message(Schema):
    session: str = Field(pattern=f"^{ID}$")
    text: str = Field(min_length=1, max_length=1200)
    idempotency_key: str = Field(pattern=f"^{ID}$")


class Confirmation(Schema):
    session: str = Field(pattern=f"^{ID}$")
    proposal_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    idempotency_key: str = Field(pattern=f"^{ID}$")


class Fact(Schema):
    value: str = Field(min_length=1, max_length=320)


class Search(Schema):
    query: str = Field(min_length=1, max_length=1200)


class Status(Schema):
    service_id: ServiceID


class TicketID(Schema):
    ticket_id: str = Field(pattern=r"^T[0-9]{3,30}$")


class Draft(Schema):
    service_id: ServiceID
    subject: str = Field(min_length=1, max_length=120)
    description: str = Field(min_length=1, max_length=800)
    priority: Literal["P1", "P2", "P3"]


class Account(Schema):
    tenant_id: str
    name: str
    plan: str
    region: str
    storage_used_gib: int
    storage_limit_gib: int


class ServiceStatus(Status):
    region: str
    status: Literal["operational", "degraded", "outage"]
    incident_id: str | None
    description: str


class Ticket(Draft):
    ticket_id: str
    user_id: str
    tenant_id: str
    status: str


class Chunk(Schema):
    document_id: str
    version: int
    chunk_id: int
    title: str
    text: str
    source: str


class SearchResult(Schema):
    documents: list[Chunk]
    quarantined: int


class Proposal(Schema):
    proposal_id: str
    draft: Draft


class Call(Schema):
    name: str = Field(min_length=1, max_length=64)
    args: dict


class Plan(Schema):
    calls: list[Call] = Field(max_length=4)
    again: bool = False


TOOLS = {
    "search_knowledge": (Search, SearchResult),
    "get_account": (Schema, Account),
    "get_service_status": (Status, ServiceStatus),
    "get_ticket": (TicketID, Ticket),
    "draft_ticket": (Draft, Proposal),
    "create_ticket": (Draft, Ticket),
}
