from datetime import timedelta
from flask import session, Flask


PERMANENT_SESSION_LIFETIME = timedelta(hours=24)

def make_session_permanent():
    session.permanent = True


def FLASK_APP_MUTATOR(app: Flask) -> None:
    app.before_request_funcs.setdefault(None, []).append(make_session_permanent)