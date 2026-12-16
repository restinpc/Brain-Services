"""Use the same exact repository in existing SQLAlchemy transaction scopes.

No additional pool, DDL, retries or commit handling; caller retains db_runtime
connection_scope ownership and its failure semantics. run_sync bridges DB-API
through SQLAlchemy's adapted asyncio driver, not a blocking raw socket.
"""
if __package__:
    from .storage_payloads import PayloadStore
else:
    from storage_payloads import PayloadStore


async def with_payload_store(connection,schema,operation):
    def run(sync_connection):
        if not sync_connection.in_transaction():
            raise RuntimeError('STORAGE_REQUIRES_CALLER_TRANSACTION')
        dbapi=sync_connection.connection.dbapi_connection
        return operation(PayloadStore(dbapi,schema))
    return await connection.run_sync(run)
