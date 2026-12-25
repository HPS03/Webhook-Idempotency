package io.github.hps03.webhook.gateway.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Clock;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class GatewayConfig {

    /**
     * HTTP client used to deliver webhooks. Timeouts are mandatory: without a read timeout a
     * hung receiver would pin a thread forever. Real gateways treat a timeout as "not
     * delivered" and retry, which is one of the main sources of duplicates.
     */
    @Bean
    RestClient webhookRestClient(RestClient.Builder builder, GatewayProperties properties) {
        HttpClient httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(properties.delivery().connectTimeout())
                .build();
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(properties.delivery().readTimeout());
        return builder.requestFactory(requestFactory).build();
    }

    /**
     * Virtual threads: delivering webhooks is almost pure waiting (HTTP I/O, backoff sleeps,
     * retry delays). One cheap virtual thread per delivery keeps the code simple and blocking,
     * without a big platform-thread pool.
     */
    @Bean(destroyMethod = "close")
    ExecutorService deliveryExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
