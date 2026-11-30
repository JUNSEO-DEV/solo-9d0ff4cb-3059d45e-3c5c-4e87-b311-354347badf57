"""Bootstrap a real PostgreSQL server for local integration tests.

The CI/container image normally provides Postgres via docker-compose. This
sandbox has no Docker daemon, so we use the pip-packaged ``pgserver`` binary
distribution plus an LD_PRELOAD passwd shim (the sandbox uid is absent from
/etc/passwd, which initdb rejects). Tests skip cleanly when the pieces are
missing, so plain ``pytest`` without Postgres still works.
"""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

_SHIM_DIR = Path("/tmp/pgshim")
_SHIM_SO = _SHIM_DIR / "redir.so"
_SHIM_PASSWD = _SHIM_DIR / "passwd"
_SHIM_GROUP = _SHIM_DIR / "group"


def _ensure_passwd_shim() -> None:
    _SHIM_DIR.mkdir(parents=True, exist_ok=True)
    if not _SHIM_PASSWD.exists():
        _SHIM_PASSWD.write_text(Path("/etc/passwd").read_text())
        with _SHIM_PASSWD.open("a") as f:
            f.write("node:x:1001:1001:node:/home/node:/bin/bash\n")
    if not _SHIM_GROUP.exists():
        _SHIM_GROUP.write_text(Path("/etc/group").read_text())
        with _SHIM_GROUP.open("a") as f:
            f.write("node:x:1001:\n")
    if not _SHIM_SO.exists():
        src = _SHIM_DIR / "redir.c"
        src.write_text(
            """
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <pwd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>

static struct passwd _pw;
static char _name[256], _passwd[256], _gecos[256], _dir[256], _shell[256];

static void _copy_pw(struct passwd *q) {
    _pw = *q;
    snprintf(_name, sizeof _name, "%s", q->pw_name ? q->pw_name : "");
    snprintf(_passwd, sizeof _passwd, "%s", q->pw_passwd ? q->pw_passwd : "");
    snprintf(_gecos, sizeof _gecos, "%s", q->pw_gecos ? q->pw_gecos : "");
    snprintf(_dir, sizeof _dir, "%s", q->pw_dir ? q->pw_dir : "");
    snprintf(_shell, sizeof _shell, "%s", q->pw_shell ? q->pw_shell : "");
    _pw.pw_name = _name; _pw.pw_passwd = _passwd; _pw.pw_gecos = _gecos;
    _pw.pw_dir = _dir; _pw.pw_shell = _shell;
}

static struct passwd *_lookup(uid_t uid, const char *nam) {
    const char *path = getenv("FAKE_PASSWD");
    if (!path) return NULL;
    FILE *f = fopen(path, "r");
    if (!f) return NULL;
    struct passwd *q, *found = NULL;
    while ((q = fgetpwent(f)) != NULL) {
        if ((nam && q->pw_name && strcmp(q->pw_name, nam) == 0) ||
            (nam == NULL && q->pw_uid == uid)) {
            _copy_pw(q); found = &_pw; break;
        }
    }
    endpwent(); fclose(f);
    return found;
}

struct passwd *getpwuid(uid_t uid) {
    struct passwd *(*real)(uid_t) = dlsym(RTLD_NEXT, "getpwuid");
    struct passwd *p = real(uid);
    return p ? p : _lookup(uid, NULL);
}

int getpwuid_r(uid_t uid, struct passwd *res, char *buf, size_t buflen,
               struct passwd **out) {
    int (*real)(uid_t, struct passwd *, char *, size_t, struct passwd **) =
        dlsym(RTLD_NEXT, "getpwuid_r");
    int err = real(uid, res, buf, buflen, out);
    if (err == 0 && *out) return 0;
    struct passwd *p = _lookup(uid, NULL);
    if (!p) return err ? err : ENOENT;
    size_t need = strlen(p->pw_name) + strlen(p->pw_passwd) + strlen(p->pw_gecos)
             + strlen(p->pw_dir) + strlen(p->pw_shell) + 5;
    if (need > buflen) return ERANGE;
    *res = *p;
    char *w = buf;
    #define C(field) do { res->field = w; strcpy(w, p->field); w += strlen(w) + 1; } while (0)
    C(pw_name); C(pw_passwd); C(pw_gecos); C(pw_dir); C(pw_shell);
    *out = res;
    return 0;
}

struct passwd *getpwnam(const char *nam) {
    struct passwd *(*real)(const char *) = dlsym(RTLD_NEXT, "getpwnam");
    struct passwd *p = real(nam);
    return p ? p : _lookup((uid_t)-1, nam);
}
"""
        )
        import subprocess

        subprocess.run(
            ["gcc", "-shared", "-fPIC", "-o", str(_SHIM_SO), str(src), "-ldl"],
            check=True,
        )


def is_available() -> bool:
    try:
        import pgserver  # noqa: F401
    except Exception:
        return False
    from shutil import which

    return which("gcc") is not None


class PgHarness:
    """A throwaway PostgreSQL cluster + matching DATABASE_URL env settings."""

    def __init__(self) -> None:
        _ensure_passwd_shim()
        import pgserver

        self._pgserver = pgserver
        self.tmp = tempfile.mkdtemp(prefix="pgitest-")
        self._old_env: dict[str, str] = {}
        self.server = None

    def start(self) -> str:
        for key in ("LD_PRELOAD", "FAKE_PASSWD", "FAKE_GROUP", "XDG_RUNTIME_DIR"):
            self._old_env[key] = os.environ.get(key, "")
        os.environ["LD_PRELOAD"] = str(_SHIM_SO)
        os.environ["FAKE_PASSWD"] = str(_SHIM_PASSWD)
        os.environ["FAKE_GROUP"] = str(_SHIM_GROUP)
        os.environ["XDG_RUNTIME_DIR"] = "/tmp/runtime-1001"
        Path("/tmp/runtime-1001").mkdir(exist_ok=True)
        self.server = self._pgserver.get_server(self.tmp)
        # SQLAlchemy needs host/port params; pgserver exposes a unix socket.
        uri = self.server.get_uri()
        return uri

    def stop(self) -> None:
        if self.server is not None:
            try:
                self.server.cleanup()
            except Exception:
                pass
        for key, val in self._old_env.items():
            if val == "":
                os.environ.pop(key, None)
            else:
                os.environ[key] = val
