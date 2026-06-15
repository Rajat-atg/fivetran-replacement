# Build from the repo root:
#   docker build -f streaming/dataflow/Dockerfile -t <image> .
#
# The build context must be the repo root so the data_quality/src packages
# (dq_handlers, streaming.dq_rules) can be copied in alongside the pipeline code.

FROM gcr.io/dataflow-templates-base/python311-template-launcher-base:flex_templates_base_image_release_20260413_RC01 AS template_launcher

FROM apache/beam_python3.11_sdk:2.68.0

WORKDIR /pipeline

COPY --from=template_launcher \
  /opt/google/dataflow/python_template_launcher \
  /opt/google/dataflow/python_template_launcher

COPY streaming/dataflow/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Dataflow pipeline code
COPY streaming/dataflow/pipeline.py .
COPY streaming/dataflow/setup.py .
COPY streaming/dataflow/transforms/ ./transforms/
COPY streaming/dataflow/utils/ ./utils/

# Shared DQ library — required by transforms/dq.py (StreamingDQHandler)
# and utils/post_dq.py (SP execution).
# Copied to /pipeline so both packages are importable as:
#   from dq_handlers.stream_handler import StreamingDQHandler
#   from streaming.dq_rules import DQRules
COPY data_quality/src/dq_handlers/ ./dq_handlers/
COPY data_quality/src/streaming/ ./streaming/

RUN pip install --no-cache-dir --no-deps -e .

ENV PYTHONPATH="/pipeline"
ENV FLEX_TEMPLATE_PYTHON_PY_FILE="/pipeline/pipeline.py"
ENV FLEX_TEMPLATE_PYTHON_REQUIREMENTS_FILE="/pipeline/requirements.txt"
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="/pipeline/setup.py"

ENTRYPOINT ["/opt/google/dataflow/python_template_launcher"]
