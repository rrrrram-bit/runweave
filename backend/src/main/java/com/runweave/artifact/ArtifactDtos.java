package com.runweave.artifact;

import com.runweave.common.domain.ArtifactStatus;

import java.time.Instant;
import java.util.UUID;

public final class ArtifactDtos {

    private ArtifactDtos() {
    }

    public record ArtifactResponse(
            UUID id,
            String filename,
            String contentType,
            String format,
            long fileSize,
            String sha256Checksum,
            ArtifactStatus status,
            Instant createdAt
    ) {
        public static ArtifactResponse from(Artifact artifact) {
            return new ArtifactResponse(
                    artifact.getId(),
                    artifact.getFilename(),
                    artifact.getContentType(),
                    artifact.getFormat(),
                    artifact.getFileSize(),
                    artifact.getSha256Checksum(),
                    artifact.getStatus(),
                    artifact.getCreatedAt()
            );
        }
    }
}
