# Base AWS Lambda Python 3.10 image
FROM public.ecr.aws/lambda/python:3.10

# Install dependencies needed for uv installer
RUN yum install -y tar gzip xz && yum clean all

# Install uv (standalone binary)
RUN curl -LsSf --proto "=https" --tlsv1.2 -f https://astral.sh/uv/install.sh | sh && \
    mv /root/.local/bin/uv /usr/local/bin/uv

# Copy application code into Lambda task root
COPY pyproject.toml uv.lock ${LAMBDA_TASK_ROOT}/
COPY restore_rds_from_snapshot ${LAMBDA_TASK_ROOT}/restore_rds_from_snapshot

# use lockfile to install dependencies
RUN uv sync --no-build

# Expose Lambda runtime port
EXPOSE 8080

# Lambda entrypoint (module.function)
CMD [ "parquet_to_rds.lambda_handler" ]
