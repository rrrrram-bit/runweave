package com.runweave.artifact;

import com.runweave.auth.AuthenticatedUser;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.Resource;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1")
public class ArtifactController {

    private final ArtifactService artifactService;

    public ArtifactController(ArtifactService artifactService) {
        this.artifactService = artifactService;
    }

    @GetMapping("/jobs/{jobId}/artifacts")
    public List<ArtifactDtos.ArtifactResponse> listJobArtifacts(
            @AuthenticationPrincipal AuthenticatedUser user,
            @PathVariable UUID jobId) {
        return artifactService.listReadyArtifactsForJob(user, jobId);
    }

    @GetMapping("/artifacts/{artifactId}/download")
    public ResponseEntity<Resource> downloadArtifact(
            @AuthenticationPrincipal AuthenticatedUser user,
            @PathVariable UUID artifactId) {
        ArtifactService.ArtifactDownload download = artifactService.getDownloadableArtifact(user, artifactId);
        Artifact artifact = download.artifact();

        MediaType mediaType;
        try {
            mediaType = MediaType.parseMediaType(artifact.getContentType());
        } catch (InvalidMediaTypeException ex) {
            mediaType = MediaType.APPLICATION_OCTET_STREAM;
        }

        ContentDisposition contentDisposition = ContentDisposition.attachment()
                .filename(artifact.getFilename())
                .build();

        return ResponseEntity.ok()
                .contentType(mediaType)
                .contentLength(artifact.getFileSize())
                .header(HttpHeaders.CONTENT_DISPOSITION, contentDisposition.toString())
                .header("X-Content-Type-Options", "nosniff")
                .header("X-Artifact-Sha256", artifact.getSha256Checksum())
                .body(download.resource());
    }
}
