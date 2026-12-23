package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.config.RunWeaveProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * Registers the hardened webhook transport components for worker execution.
 */
@Configuration
@Profile({"worker", "all"})
public class WebhookHandlerConfiguration {

    @Bean
    public WebhookTransportOptions webhookTransportOptions() {
        return WebhookTransportOptions.defaults();
    }

    @Bean
    public BoundedJsonRequestSerializer boundedJsonRequestSerializer(ObjectMapper objectMapper) {
        return new BoundedJsonRequestSerializer(objectMapper);
    }

    @Bean
    public WebhookPayloadParser webhookPayloadParser(
            BoundedJsonRequestSerializer serializer,
            WebhookTransportOptions options
    ) {
        return new WebhookPayloadParser(serializer, options);
    }

    @Bean
    @ConditionalOnMissingBean(WebhookHttpClientFactory.class)
    public WebhookHttpClientFactory webhookHttpClientFactory(WebhookTransportOptions options) {
        return new WebhookHttpClientFactory(options);
    }

    @Bean
    public WebhookResponseReader webhookResponseReader(WebhookTransportOptions options) {
        return new WebhookResponseReader(options);
    }

    @Bean(destroyMethod = "close")
    public WebhookTransportExecutor webhookTransportExecutor(RunWeaveProperties properties) {
        int workerConcurrency = properties.worker() != null ? properties.worker().maxConcurrency() : 0;
        int concurrency = Math.max(WebhookTransportExecutor.DEFAULT_MAX_CONCURRENCY, workerConcurrency);
        return new WebhookTransportExecutor(concurrency);
    }

    @Bean
    public WebhookTransportClient webhookTransportClient(
            WebhookHttpClientFactory clientFactory,
            WebhookResponseReader responseReader,
            WebhookTransportExecutor transportExecutor
    ) {
        return new WebhookTransportClient(clientFactory, responseReader, transportExecutor);
    }
}
