from cdcmerge.events import ChangeEvent


def row(name="ana silva", email="ana@example.com", tier="bronze"):
    return {"name": name, "email": email, "tier": tier}


def ins(key, lsn, **kw):
    return ChangeEvent(f"e{lsn}", "c", key, lsn, row(**kw))


def upd(key, lsn, **kw):
    return ChangeEvent(f"e{lsn}", "u", key, lsn, row(**kw))


def dele(key, lsn):
    return ChangeEvent(f"e{lsn}", "d", key, lsn, None)
