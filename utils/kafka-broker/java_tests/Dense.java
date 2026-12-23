package kafkahouse;

import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;

/** The tests of Kafka count offsets from 0 without gaps. Replaces each offset by the number of records before it, and back. */
class Dense
{
    static long[] offsets(TopicPartition tp)
    {
        return Arrays.stream(KafkaHouse.control("offsets/" + tp.topic() + "/" + tp.partition()).split(",")).filter(x -> !x.isEmpty()).mapToLong(Long::parseLong).toArray();
    }

    static long toDense(TopicPartition tp, long offset) { return offset < 0 ? offset : toDense(offsets(tp), offset); }
    static long toDense(long[] all, long offset)
    {
        if (all.length == 0) return offset < (1L << 40) ? offset : 0;
        int i = Arrays.binarySearch(all, offset);
        if (i >= 0) return i;
        /// Behind the end keeps its distance, so that it stays wrong.
        return all.length > 0 && offset > all[all.length - 1] ? all.length + (offset - all[all.length - 1] - 1) : -i - 1;
    }
    static long toReal(TopicPartition tp, long n)
    {
        long[] all = offsets(tp);
        return n < 0 || all.length == 0 ? n : n < all.length ? all[(int) n] : all[all.length - 1] + 1 + (n - all.length);
    }

    static OffsetAndMetadata toDense(TopicPartition tp, OffsetAndMetadata o) { return new OffsetAndMetadata(toDense(tp, o.offset()), o.leaderEpoch(), o.metadata()); }
    static OffsetAndMetadata toReal(TopicPartition tp, OffsetAndMetadata o) { return new OffsetAndMetadata(toReal(tp, o.offset()), o.leaderEpoch(), o.metadata()); }

    static Object call(Object target, Method m, Object[] args) throws Throwable
    {
        try { return m.invoke(target, args); } catch (InvocationTargetException e) { throw e.getCause(); }
    }

    /** The number of records before a stored one does not change, so do not ask for every record. */
    static final Map<TopicPartition, long[]> known = new ConcurrentHashMap<>();
    static long storedToDense(TopicPartition tp, long offset)
    {
        if (Arrays.binarySearch(known.getOrDefault(tp, new long[0]), offset) < 0) known.put(tp, offsets(tp));
        return toDense(known.get(tp), offset);
    }

    static RecordMetadata convert(RecordMetadata m)
    {
        if (m == null || !m.hasOffset()) return m;
        return new RecordMetadata(new TopicPartition(m.topic(), m.partition()), storedToDense(new TopicPartition(m.topic(), m.partition()), m.offset()), 0,
            m.hasTimestamp() ? m.timestamp() : -1, m.serializedKeySize(), m.serializedValueSize());
    }

    @SuppressWarnings("unchecked")
    static <K, V> Producer<K, V> producer(Producer<K, V> real)
    {
        return (Producer<K, V>) Proxy.newProxyInstance(Dense.class.getClassLoader(), new Class<?>[]{Producer.class}, (p, m, args) ->
        {
            if (!m.getName().equals("send")) return call(real, m, args);
            if (args.length == 2 && args[1] != null)
            {
                Callback c = (Callback) args[1];
                args[1] = (Callback) (metadata, e) -> c.onCompletion(convert(metadata), e);
            }
            Future<RecordMetadata> f = (Future<RecordMetadata>) call(real, m, args);
            return new Future<RecordMetadata>()
            {
                public boolean cancel(boolean x) { return f.cancel(x); }
                public boolean isCancelled() { return f.isCancelled(); }
                public boolean isDone() { return f.isDone(); }
                public RecordMetadata get() throws InterruptedException, ExecutionException { return convert(f.get()); }
                public RecordMetadata get(long t, TimeUnit u) throws InterruptedException, ExecutionException, TimeoutException { return convert(f.get(t, u)); }
            };
        });
    }

    static <T> Map<TopicPartition, T> mapped(Map<TopicPartition, T> in, java.util.function.BiFunction<TopicPartition, T, T> f)
    {
        var out = new HashMap<TopicPartition, T>();
        in.forEach((tp, x) -> out.put(tp, x == null ? null : f.apply(tp, x)));
        return out;
    }

    static <K, V> ConsumerRecords<K, V> convert(ConsumerRecords<K, V> in)
    {
        var out = new LinkedHashMap<TopicPartition, List<ConsumerRecord<K, V>>>();
        for (TopicPartition tp : in.partitions())
        {
            long[] all = offsets(tp);
            var list = new ArrayList<ConsumerRecord<K, V>>();
            for (var r : in.records(tp))
                list.add(new ConsumerRecord<>(r.topic(), r.partition(), toDense(all, r.offset()), r.timestamp(), r.timestampType(), r.serializedKeySize(),
                    r.serializedValueSize(), r.key(), r.value(), r.headers(), r.leaderEpoch()));
            out.put(tp, list);
        }
        return new ConsumerRecords<>(out, mapped(in.nextOffsets(), Dense::toDense));
    }

    @SuppressWarnings("unchecked")
    static <K, V> Consumer<K, V> consumer(Consumer<K, V> real)
    {
        return (Consumer<K, V>) Proxy.newProxyInstance(Dense.class.getClassLoader(), new Class<?>[]{Consumer.class}, (p, m, args) ->
        {
            switch (m.getName())
            {
                case "seek":
                    TopicPartition to = (TopicPartition) args[0];
                    if (args[1] instanceof Long n) args[1] = toReal(to, n);
                    else { var o = (OffsetAndMetadata) args[1]; args[1] = new OffsetAndMetadata(toReal(to, o.offset()), o.leaderEpoch(), o.metadata()); }
                    return call(real, m, args);
                case "poll":
                    try { return convert((ConsumerRecords<K, V>) call(real, m, args)); }
                    catch (OffsetOutOfRangeException e) { throw new OffsetOutOfRangeException(mapped(e.offsetOutOfRangePartitions(), (tp, o) -> toDense(tp, o))); }
                case "position": return toDense((TopicPartition) args[0], (Long) call(real, m, args));
                case "beginningOffsets": case "endOffsets":
                    return mapped((Map<TopicPartition, Long>) call(real, m, args), (tp, o) -> toDense(tp, o));
                case "offsetsForTimes":
                    return mapped((Map<TopicPartition, OffsetAndTimestamp>) call(real, m, args), (tp, o) -> new OffsetAndTimestamp(toDense(tp, o.offset()), o.timestamp(), o.leaderEpoch()));
                case "committed":
                    return mapped((Map<TopicPartition, OffsetAndMetadata>) call(real, m, args), Dense::toDense);
                case "commitSync": case "commitAsync":
                    for (int i = 0; args != null && i < args.length; ++i)
                    {
                        if (args[i] instanceof Map<?, ?> offsets)
                            args[i] = mapped((Map<TopicPartition, OffsetAndMetadata>) offsets, Dense::toReal);
                        else if (args[i] instanceof OffsetCommitCallback c)
                            args[i] = (OffsetCommitCallback) (offsets, e) -> c.onComplete(offsets == null ? null : mapped(offsets, Dense::toDense), e);
                    }
                    return call(real, m, args);
                default: return call(real, m, args);
            }
        });
    }
}
