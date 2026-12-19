"""PostgreSQL access: two connection pools (ingest / restore), transaction
helpers, SERIALIZABLE retry and reconnect-after-failover."""
import contextlib
import random
import threading
import time
import weakref

import psycopg2
import psycopg2.extras
from psycopg2 import errors
from psycopg2.pool import ThreadedConnectionPool

from . import config

_pools = {}
_lock = threading.Lock()


def _size(name):
    return config.RESTORE_POOL_SIZE if name == "restore" else config.INGEST_POOL_SIZE


_sems = {}


def _pool(name):
    with _lock:
        if name not in _pools:
            # minconn must equal maxconn: psycopg2 *closes* any connection returned
            # beyond minconn, which would reconnect (TCP + auth) on every transaction.
            _pools[name] = ThreadedConnectionPool(
                _size(name), _size(name), config.DATABASE_URL,
                application_name=f"safenest-{name}", connect_timeout=5)
            # psycopg2 pools raise when exhausted; a semaphore makes callers wait instead
            _sems[name] = threading.BoundedSemaphore(_size(name))
        return _pools[name]


def reset_pools():
    """Drop every pooled connection (used after a failover). Pool objects are
    replaced, in-flight callers keep (and return) their own pool reference."""
    with _lock:
        for p in _pools.values():
            try:
                p.closeall()
            except Exception:
                pass
        _pools.clear()
        # semaphores are kept: the new pool has the same size


def connect(dsn=None, **kw):
    """A plain, unpooled connection (scripts, tests, site probes)."""
    return psycopg2.connect(dsn or config.DATABASE_URL, connect_timeout=5, **kw)


_last_used = weakref.WeakKeyDictionary()
IDLE_PING_SECONDS = 2.0


def _checkout(p):
    """Get a pooled connection; one that sat idle for a while (e.g. across a failover or a
    network partition) is tested first and replaced if its socket is dead. Busy connections
    are not pinged, so the hot path costs nothing."""
    for _ in range(_size("ingest") + _size("restore") + 2):
        conn = p.getconn()
        idle = time.monotonic() - _last_used.get(conn, 0.0)
        if conn.closed or idle > IDLE_PING_SECONDS:
            try:
                if conn.closed:
                    raise psycopg2.OperationalError("closed")
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.autocommit = False
            except (psycopg2.OperationalError, psycopg2.InterfaceError):
                try:
                    p.putconn(conn, close=True)
                except Exception:
                    pass
                continue
        return conn
    return p.getconn()


@contextlib.contextmanager
def tx(pool="ingest", isolation=None, readonly=False, actor=None):
    """Transaction scope: commit on success, rollback on error.

    Broken connections (e.g. the old primary just died) are discarded and the
    caller sees OperationalError, which `retrying()` turns into a reconnect.
    """
    p = _pool(pool)
    sem = _sems[pool]
    sem.acquire()
    try:
        conn = _checkout(p)
    except Exception:
        sem.release()
        raise
    broken = False
    try:
        if conn.closed:
            broken = True
            raise psycopg2.OperationalError("stale connection")
        # always set explicitly: pooled connections remember the previous setting
        conn.set_session(isolation_level=isolation or "READ COMMITTED",
                         readonly=readonly, autocommit=False)
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if actor:
                cur.execute("SELECT set_config('app.actor', %s, true)", (actor,))
            yield cur
        conn.commit()
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        broken = True
        raise
    except Exception:
        if not conn.closed:
            conn.rollback()
        raise
    finally:
        _last_used[conn] = time.monotonic()
        try:
            p.putconn(conn, close=broken or bool(conn.closed))
        except psycopg2.pool.PoolError:      # pool was reset (failover) while we were running
            try:
                conn.close()
            except Exception:
                pass
        sem.release()


def retrying(fn, attempts=6, base=0.3):
    """Run fn(); retry on serialization failure / deadlock / lost connection."""
    for i in range(attempts):
        try:
            return fn()
        except (errors.SerializationFailure, errors.DeadlockDetected):
            time.sleep(random.uniform(0, base * (i + 1)))
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if i == attempts - 1:
                raise
            reset_pools()                      # new connections reach the new primary
            time.sleep(base * (i + 1))
    raise RuntimeError("retry attempts exhausted")


def one(sql, params=None, pool="ingest"):
    with tx(pool) as cur:
        cur.execute(sql, params)
        return cur.fetchone()


def all_(sql, params=None, pool="ingest"):
    with tx(pool, readonly=True) as cur:
        cur.execute(sql, params)
        return cur.fetchall()
