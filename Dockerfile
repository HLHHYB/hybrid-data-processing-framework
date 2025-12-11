# Multi-stage build for hybrid data processing framework
FROM openjdk:8-jdk-alpine as builder

# Install SBT
RUN apk add --no-cache curl bash

# Install SBT
ENV SBT_VERSION 1.9.7
RUN curl -L -o sbt-$SBT_VERSION.zip https://github.com/sbt/sbt/releases/download/v$SBT_VERSION/sbt-$SBT_VERSION.zip && \
    unzip sbt-$SBT_VERSION.zip -d /opt && \
    rm sbt-$SBT_VERSION.zip

ENV PATH="/opt/sbt/bin:${PATH}"

# Set working directory
WORKDIR /app

# Copy build files
COPY build.sbt .
COPY project/ project/

# Download dependencies
RUN sbt update

# Copy source code
COPY src/ src/

# Build the application
RUN sbt clean compile stage

# Runtime image
FROM openjdk:8-jre-alpine

# Install required packages
RUN apk add --no-cache bash curl

# Create app user
RUN addgroup -g 1001 app && \
    adduser -D -s /bin/bash -u 1001 -G app app

# Set working directory
WORKDIR /opt/app

# Copy built application from builder stage
COPY --from=builder /app/target/universal/stage/ .
COPY --from=builder /app/src/main/resources/ ./conf/

# Create directories
RUN mkdir -p /opt/logs /opt/data && \
    chown -R app:app /opt/app /opt/logs /opt/data

# Switch to app user
USER app

# Expose ports
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Set environment variables
ENV JAVA_OPTS="-Xmx2g -Xms1g -Dconfig.file=conf/application.conf"
ENV APP_HOME="/opt/app"

# Default command
ENTRYPOINT ["./bin/hybrid-data-processing-framework"]
CMD ["--server"]