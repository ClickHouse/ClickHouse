package kafkahouse;

import java.util.List;
import java.util.stream.Stream;
import org.apache.kafka.common.test.ClusterInstance;
import org.junit.jupiter.api.extension.*;

/** Gives the tests of Apache Kafka a running KafkaHouse cluster in place of a Kafka cluster. */
public class KafkaHouseExtension implements TestTemplateInvocationContextProvider
{
    public boolean supportsTestTemplate(ExtensionContext context) { return true; }

    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(ExtensionContext context)
    {
        KafkaHouse cluster = new KafkaHouse();
        return Stream.of(new TestTemplateInvocationContext()
        {
            public String getDisplayName(int index) { return context.getRequiredTestMethod().getName(); }

            public List<Extension> getAdditionalExtensions()
            {
                return List.of(
                    (BeforeEachCallback) x -> { ++KafkaHouse.test; KafkaHouse.control("reset"); },
                    new ParameterResolver()
                    {
                        public boolean supportsParameter(ParameterContext p, ExtensionContext x) { return p.getParameter().getType() == ClusterInstance.class; }
                        public Object resolveParameter(ParameterContext p, ExtensionContext x) { return cluster; }
                    });
            }
        });
    }
}
