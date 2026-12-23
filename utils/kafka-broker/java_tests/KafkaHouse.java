package kafkahouse;

import java.net.URI;
import java.net.http.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import kafka.server.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.*;
import org.apache.kafka.server.fault.FaultHandlerException;

public class KafkaHouse implements ClusterInstance
{
    static String control(String path)
    {
        try
        {
            var r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(System.getenv("CONTROL") + "/" + path)).build(), HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() != 200)
                throw new RuntimeException("control: " + r.body());
            return r.body();
        }
        catch (java.io.IOException | InterruptedException e) { throw new RuntimeException(e); }
    }

    static UnsupportedOperationException internals(String what) { return new UnsupportedOperationException("needs the inside of a Kafka broker: " + what); }

    public Type type() { return Type.KRAFT; }
    /** Only the ids are real. */
    public Map<Integer, KafkaBroker> brokers() { var m = new TreeMap<Integer, KafkaBroker>(); for (int i = 1; i <= 3; ++i) m.put(i, null); return m; }
    public Map<Integer, ControllerServer> controllers() { throw internals("controllers"); }
    public ClusterConfig config() { return ClusterConfig.defaultBuilder().build(); }
    public Set<Integer> controllerIds() { throw internals("controllerIds"); }
    public ListenerName clientListener() { return new ListenerName("PLAINTEXT"); }
    public ListenerName controllerListenerName() { throw internals("controllerListenerName"); }
    public String bootstrapServers() { return System.getenv("BOOTSTRAP"); }
    public String bootstrapControllers() { throw internals("bootstrapControllers"); }
    public String clusterId() { throw internals("clusterId"); }
    public Map<String, Object> setClientSslConfig(Map<String, Object> configs) { return configs; }
    public Set<GroupProtocol> supportedGroupProtocols() { return Set.of(GroupProtocol.CLASSIC); }
    public Optional<FaultHandlerException> firstFatalException() { return Optional.empty(); }
    public Optional<FaultHandlerException> firstNonFatalException() { return Optional.empty(); }
    public void shutdownBroker(int id) { control("stop/" + id); }
    public void startBroker(int id) { control("start/" + id); }
    public void restartBroker(int id, Map<String, Object> overrides) { control("stop/" + id); control("start/" + id); }
    public void restartBrokersWithSwappedClientListenerPorts(int a, int b) { throw internals("listener ports"); }
    public void createTopic(String topic, int partitions, short replicas, Map<String, String> props) { control("topic/" + topic + "/" + partitions); }
    public void waitTopicCreation(String topic, int partitions) { control("topic/" + topic + "/" + partitions); }
    public void ensureConsistentMetadata() { }
    public void waitForReadyBrokers() { }
    public void start() { }
    public boolean started() { return true; }
    public void stop() { }
    public boolean stopped() { return false; }

    /** The tests share the servers, and many use the same group. */
    static int test = 0;

    public <K, V> Consumer<K, V> consumer(Map<String, Object> configs)
    {
        var c = new HashMap<>(configs);
        c.putIfAbsent(ConsumerConfig.GROUP_ID_CONFIG, "group");
        if (!"".equals(c.get(ConsumerConfig.GROUP_ID_CONFIG)))
            c.computeIfPresent(ConsumerConfig.GROUP_ID_CONFIG, (k, v) -> v + "-" + test);
        c.values().removeIf(Objects::isNull);
        c.putIfAbsent("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        c.putIfAbsent("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        c.putIfAbsent("auto.offset.reset", "earliest");
        c.putIfAbsent("bootstrap.servers", bootstrapServers());
        return Dense.consumer(new KafkaConsumer<>(c));
    }

    public <K, V> org.apache.kafka.clients.producer.Producer<K, V> producer(Map<String, Object> configs)
    {
        var c = new HashMap<>(configs);
        c.putIfAbsent("compression.type", System.getenv("COMPRESSION"));
        return Dense.producer(ClusterInstance.super.producer(c));
    }
}
