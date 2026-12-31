package io.stintflow.aws;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import io.stintflow.spi.WorkflowRef;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * The correction log queries by {@code definition}, a DynamoDB reserved word: DynamoDB (and the floci emulator) refuse it
 * in an expression unless it goes through an {@code #name} placeholder. No Docker needed: a recording client stands in.
 */
class DynamoDbCorrectionLogQueryTest {

    private static final Pattern PLACEHOLDER = Pattern.compile("#\\w+");
    private static final Pattern BARE_DEFINITION = Pattern.compile("(?<![#:\\w])definition(?!\\w)");

    @Test
    void the_query_reaches_definition_through_a_placeholder_because_it_is_a_reserved_word() throws Exception {
        List<QueryRequest> sent = new ArrayList<>();
        DynamoDbClient recording = (DynamoDbClient) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { DynamoDbClient.class }, (proxy, method, args) -> {
                    if (method.getName().equals("query") && args != null && args[0] instanceof QueryRequest request) {
                        sent.add(request);
                        return QueryResponse.builder().items(List.of()).build();
                    }
                    if (method.getName().equals("close")) {
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        DynamoDbCorrectionLog log = new DynamoDbCorrectionLog(recording, "corrections", Duration.ofDays(400),
                InstantSource.system());

        log.of(WorkflowRef.parse("reports:send-report:1.0.0")).toCompletableFuture().get();

        assertThat(sent).hasSize(1);
        QueryRequest request = sent.get(0);
        String expression = request.keyConditionExpression();
        assertThat(BARE_DEFINITION.matcher(expression).find())
                .as("'definition' is a reserved word and cannot be written bare in: %s", expression).isFalse();
        Matcher placeholders = PLACEHOLDER.matcher(expression);
        int count = 0;
        while (placeholders.find()) {
            count++;
            assertThat(request.expressionAttributeNames()).as("the placeholder %s is declared", placeholders.group())
                    .containsKey(placeholders.group());
        }
        assertThat(count).isPositive();
        assertThat(request.expressionAttributeNames()).containsValue("definition");
        assertThat(request.expressionAttributeValues()).containsKey(":d");
    }
}
