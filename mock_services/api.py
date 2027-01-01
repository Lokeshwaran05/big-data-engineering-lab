"""A local REST, webhook and GraphQL API for trying out the API connectors.

Run it with: uvicorn mock_services.api:app
"""

import strawberry
from fastapi import FastAPI, HTTPException, Request, Response
from strawberry.fastapi import GraphQLRouter

USERS = [
    {"id": i, "name": f"user{i}", "address": {"city": f"city{i % 3}"}, "tags": ["a", "b"]}
    for i in range(1, 26)
]

app = FastAPI(title="lakehouse-agent-bench mock API")
app.state.received = []
app.state.limited_calls = 0


@app.get("/")
def index():
    return {"status": "ok"}


@app.get("/users/page")
def users_by_page(page: int = 1, size: int = 10):
    return {"data": {"items": USERS[(page - 1) * size : page * size]}}


@app.get("/users/offset")
def users_by_offset(offset: int = 0, limit: int = 10):
    return USERS[offset : offset + limit]


@app.get("/users/cursor")
def users_by_cursor(cursor: int = 0):
    end = cursor + 10
    return {"items": USERS[cursor:end], "next_cursor": end if end < len(USERS) else None}


@app.get("/users/link")
def users_by_link(request: Request, response: Response, page: int = 1):
    if page * 10 < len(USERS):
        url = request.url.include_query_params(page=page + 1)
        response.headers["Link"] = f'<{url}>; rel="next"'
    return USERS[(page - 1) * 10 : page * 10]


@app.get("/users/foreign-link")
def users_with_foreign_link(response: Response):
    response.headers["Link"] = '<http://attacker.test/steal>; rel="next"'
    return USERS[:1]


@app.get("/limited")
def limited():
    """Reject every first call of a pair, like an API that enforces a rate limit."""
    app.state.limited_calls += 1
    if app.state.limited_calls % 2:
        raise HTTPException(429, "Slow down", headers={"Retry-After": "0"})
    return [{"ok": True}]


@app.post("/webhook")
def webhook(rows: list[dict]):
    app.state.received.extend(rows)
    return {"received": len(rows)}


@strawberry.type
class User:
    id: int
    name: str


@strawberry.type
class Edge:
    node: User


@strawberry.type
class PageInfo:
    has_next_page: bool
    end_cursor: str | None


@strawberry.type
class UserConnection:
    edges: list[Edge]
    page_info: PageInfo


@strawberry.type
class Query:
    @strawberry.field
    def users(self, first: int = 10, after: str | None = None) -> UserConnection:
        start = int(after or 0)
        end = start + first
        return UserConnection(
            edges=[Edge(node=User(id=u["id"], name=u["name"])) for u in USERS[start:end]],
            page_info=PageInfo(has_next_page=end < len(USERS), end_cursor=str(end)),
        )


app.include_router(GraphQLRouter(strawberry.Schema(Query)), prefix="/graphql")
