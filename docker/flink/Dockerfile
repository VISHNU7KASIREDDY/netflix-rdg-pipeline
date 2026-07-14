# =============================================================================
# docker/flink/Dockerfile — Custom PyFlink Image
# =============================================================================
#
# Why a custom image?
# The official Flink image does not include PyFlink or the Python dependencies
# needed by our pipeline. We extend it with:
#   1. Python 3.11 (closest to 3.12 available in Flink base)
#   2. PyFlink matching the Flink version
#   3. Our pipeline dependencies (confluent-kafka, pydantic, etc.)
#   4. Our application code mounted as a volume (not baked in, for hot reload)
#
# Netflix equivalent:
#   Netflix builds a custom Flink Docker image with all internal libraries
#   pre-installed and deploys it to their Kubernetes cluster.
# =============================================================================

FROM flink:1.18.1-scala_2.12-java11

# Install Python 3.11 and pip
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
        python3.11 \
        python3.11-dev \
        python3-pip \
        build-essential \
        libssl-dev \
        libffi-dev \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Make python3.11 the default python3
RUN update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.11 1 && \
    update-alternatives --install /usr/bin/python python3 /usr/bin/python3.11 1

# Set PYFLINK_PYTHON so Flink uses our Python installation
ENV PYFLINK_PYTHON=/usr/bin/python3.11

# Install PyFlink — must match the Flink version exactly
RUN pip3 install --no-cache-dir apache-flink==1.18.1

# Install pipeline Python dependencies
RUN pip3 install --no-cache-dir \
    confluent-kafka==2.4.0 \
    pydantic==2.7.1 \
    pydantic-settings==2.3.0 \
    python-dotenv==1.0.1 \
    faker==25.2.0 \
    orjson==3.10.3 \
    python-json-logger==2.0.7

# Set PYTHONPATH so Flink can import our pipeline modules
ENV PYTHONPATH=/opt/flink/jobs:/opt/flink/processors:/opt/flink:/opt/flink/graph:/opt/flink/models:/opt/flink/utils

# Working directory inside container
WORKDIR /opt/flink
