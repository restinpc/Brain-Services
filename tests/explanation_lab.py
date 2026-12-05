"""Destructive fixture tests may use only an explicitly owned lab database."""
import os
from pathlib import Path
from urllib.parse import urlparse, parse_qs
from sqlalchemy import text


def checked_dsn():
    dsn=os.getenv('BRAIN_EXPLANATION_TEST_MYSQL','')
    if not dsn:return dsn
    u=urlparse(dsn)
    if u.hostname=='127.0.0.1' and u.port==33641 and u.path=='/brain':return dsn
    root=Path(os.getenv('BRAIN_EXPLANATION_LAB_ROOT','/nonexistent')).resolve()
    socket=parse_qs(u.query).get('unix_socket',[])
    owned=(root.parent==Path('/brain/labs') and root.name.startswith('details-')
        and (root/'OWNER').is_file()
        and (root/'OWNER').read_text().startswith('Brain Details integration lab;'))
    if u.scheme!='mysql+aiomysql' or u.hostname not in (None,'localhost') or u.port is not None or u.path!='/brain' or socket!=[str(root/'mysql.sock')] or not owned:
        raise RuntimeError('explicit isolated MySQL laboratory required')
    return dsn


async def check_database(engine):
    if not parse_qs(urlparse(str(engine.url)).query).get('unix_socket'):return
    root=Path(os.environ['BRAIN_EXPLANATION_LAB_ROOT']).resolve()
    async with engine.connect() as conn:
        datadir,network=(await conn.execute(text('SELECT @@datadir,@@skip_networking'))).one()
    if Path(datadir).resolve()!=root/'mysql-bounded' or int(network)!=1:
        raise RuntimeError('refusing non-lab MySQL instance before fixture writes')
