"""Schemathesis hooks for scripts/contract-test.sh.

Every POST of this service sits behind the Idempotency-Key middleware
(ADR-0016, REST guideline section 2), which is enforced in every deployment
now that Postgres is the only runtime. The OpenAPI document gives the
parameter no per-request value, so Schemathesis would send the SAME key with
DIFFERENT bodies and rightly get 409 `idempotency-key-reused`. A real client
sends a fresh UUID per logical submit; this hook does the same for every
request that carries a VALID key.

Negative testing is left alone: a request that omits the header, or carries a
key the schema forbids, must still be answered 400. Replacing a forbidden key
would make the request valid while Schemathesis still expects a refusal.
"""

import re
import uuid

import schemathesis

HEADER = "Idempotency-Key"
# The schema of the IdempotencyKey parameter in apis/openapi.yaml.
VALID_KEY = re.compile(r"[ -~]{1,128}")
# Forbidden by the schema, and still forbidden after HTTP trims the value.
FORBIDDEN_KEY = "\u00e9"


@schemathesis.hook
def before_call(ctx, case, **kwargs):
    if not case.headers or HEADER not in case.headers:
        return
    key = case.headers[HEADER]
    if VALID_KEY.fullmatch(key):
        case.headers[HEADER] = str(uuid.uuid4())
    elif VALID_KEY.fullmatch(key.strip(" \t")):
        # HTTP drops the surrounding tab, so the server would see a valid key.
        case.headers[HEADER] = FORBIDDEN_KEY
