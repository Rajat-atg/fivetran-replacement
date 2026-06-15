FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    REPO_ROOT=/app \
    TERRAFORM_ROOT=/app/terraform \
    ZIP_SCRIPT_PATH=/app/scripts/zip_streaming_source.sh \
    JWT_EXPIRY_HOURS=24 \
    OKTA_ISSUER=https://integrator-5846226.okta.com/oauth2/default \
    OKTA_JWKS_URL=https://integrator-5846226.okta.com/oauth2/default/v1/keys \
    OKTA_AUDIENCE=api://default

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    unzip \
    zip \
    gnupg \
    ca-certificates \
    lsb-release \
    bash \
    && rm -rf /var/lib/apt/lists/*

# Install Terraform
ARG TERRAFORM_VERSION=1.9.8
RUN curl -fsSL -o /tmp/terraform.zip "https://releases.hashicorp.com/terraform/${TERRAFORM_VERSION}/terraform_${TERRAFORM_VERSION}_linux_amd64.zip" \
    && unzip /tmp/terraform.zip -d /usr/local/bin \
    && rm /tmp/terraform.zip \
    && terraform -version >/dev/null

# Install gcloud CLI
RUN echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" > /etc/apt/sources.list.d/google-cloud-sdk.list \
    && curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
    && apt-get update && apt-get install -y --no-install-recommends google-cloud-cli \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY ui/backend/requirements.txt /app/requirements.txt
RUN pip install -r /app/requirements.txt
RUN pip uninstall -y google || true

COPY ui/backend /app
COPY terraform /app/terraform
COPY streaming/src /app/streaming/src
COPY scripts /app/scripts
COPY db/schema /app/db/schema
COPY batch /app/batch
COPY data_quality /app/data_quality

EXPOSE 8080
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
