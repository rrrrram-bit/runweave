package com.runweave.worker;

import com.runweave.common.domain.WorkerStatus;
import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "workers")
public class Worker {

    @Id
    @Column(length = 128)
    private String id;

    @Column(nullable = false, length = 255)
    private String hostname;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private WorkerStatus status = WorkerStatus.ACTIVE;

    @Column(name = "max_concurrency", nullable = false)
    private int maxConcurrency;

    @Column(name = "active_jobs", nullable = false)
    private int activeJobs = 0;

    @Column(length = 64)
    private String version;

    @Column(name = "last_heartbeat_at", nullable = false)
    private Instant lastHeartbeatAt = Instant.now();

    @Column(name = "registered_at", nullable = false, updatable = false)
    private Instant registeredAt = Instant.now();

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getHostname() { return hostname; }
    public void setHostname(String hostname) { this.hostname = hostname; }
    public WorkerStatus getStatus() { return status; }
    public void setStatus(WorkerStatus status) { this.status = status; }
    public int getMaxConcurrency() { return maxConcurrency; }
    public void setMaxConcurrency(int maxConcurrency) { this.maxConcurrency = maxConcurrency; }
    public int getActiveJobs() { return activeJobs; }
    public void setActiveJobs(int activeJobs) { this.activeJobs = activeJobs; }
    public String getVersion() { return version; }
    public void setVersion(String version) { this.version = version; }
    public Instant getLastHeartbeatAt() { return lastHeartbeatAt; }
    public void setLastHeartbeatAt(Instant lastHeartbeatAt) { this.lastHeartbeatAt = lastHeartbeatAt; }
    public Instant getRegisteredAt() { return registeredAt; }
    public void setRegisteredAt(Instant registeredAt) { this.registeredAt = registeredAt; }
}

