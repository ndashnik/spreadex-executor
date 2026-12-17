FROM python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS base

RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*

FROM base AS build
WORKDIR /build
RUN python -m pip install --no-cache-dir --require-hashes --only-binary=:all: -r /dev/stdin <<'EOF'
pip==26.3.1 --hash=sha256:5a08f47025d7d2502ca1434017098ba9ad26ab253cbfde8065aa4accc0d22afb
EOF
RUN python -m venv --without-pip /opt/executor
ENV PATH=/opt/executor/bin:$PATH
COPY requirements.lock .
RUN pip --python /opt/executor install --no-cache-dir --require-hashes --only-binary=:all: -r requirements.lock
COPY . .
RUN pip --python /opt/executor install --no-cache-dir --no-index --no-build-isolation --no-deps . \
    && pip --python /opt/executor uninstall -y setuptools \
    && pip --python /opt/executor check
RUN python -P - <<'PY'
from pathlib import Path
from lighter.signer_client import get_signer

selected = Path(get_signer()._name)
for library in selected.parent.glob('lighter-signer-*'):
    if library != selected:
        library.unlink()
PY

FROM base AS runtime
RUN python -m pip uninstall -y pip \
    && groupadd --system executor && useradd --system --gid executor executor \
    && install -d -o executor -g executor -m 0700 /var/lib/nda-runtime/identity /run/nda/guard-control
COPY --from=build /opt/executor /opt/executor
COPY LICENSE /usr/share/doc/spreadex-executor/LICENSE
COPY licenses /usr/share/doc/spreadex-executor/licenses
COPY compose.yml /usr/share/doc/spreadex-executor/compose.yml
ENV PATH=/opt/executor/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER executor
ENTRYPOINT ["spreadex-executor"]
CMD ["run"]
