# Build from the repo root:
#   docker build -f batch/dataflow/Dockerfile -t <image> .

FROM gcr.io/dataflow-templates-base/python311-template-launcher-base:flex_templates_base_image_release_20260413_RC01 AS template_launcher

FROM apache/beam_python3.11_sdk:2.68.0

WORKDIR /pipeline

COPY --from=template_launcher \
  /opt/google/dataflow/python_template_launcher \
  /opt/google/dataflow/python_template_launcher

COPY batch/dataflow/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY batch/dataflow/pipeline.py .
COPY data_quality/src/dq_handlers/ ./dq_handlers/

ENV PYTHONPATH="/pipeline"
ENV FLEX_TEMPLATE_PYTHON_PY_FILE="/pipeline/pipeline.py"
ENV FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE="/pipeline/requirements.txt"

ENTRYPOINT ["/opt/google/dataflow/python_template_launcher"]
