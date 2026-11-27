"""Player profiles in PostgreSQL, read from the replica to put names next to ranks."""

from collections.abc import Collection

from asyncpg import Pool

# One query for the whole page. Asking per player (N+1) costs a round trip for each of them.
USERNAMES_SQL = "SELECT user_id, username FROM players WHERE user_id = ANY($1::bigint[])"


class PostgresPlayerDirectory:
    def __init__(self, replica: Pool) -> None:
        self._replica = replica

    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        if not user_ids:
            return {}
        rows = await self._replica.fetch(USERNAMES_SQL, list(user_ids))
        return {row["user_id"]: row["username"] for row in rows}
