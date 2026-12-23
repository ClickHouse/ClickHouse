(ns kafkahouse.jepsen
  "Runs the Kafka workload of Jepsen with the stock Java client. `jepsen.py` starts the servers and does the faults."
  (:gen-class)
  (:require [clojure.edn :as edn]
            [clojure.pprint :refer [pprint]]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [core :as jepsen]
                    [generator :as gen]
                    [history :as h]
                    [nemesis :as nemesis]
                    [tests :as tests]]
            [jepsen.tests.kafka :as kafka])
  (:import (java.net URI URLEncoder)
           (java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers)
           (java.time Duration)
           (java.util.concurrent ExecutionException TimeUnit)
           (org.apache.kafka.clients.consumer ConsumerRecord KafkaConsumer)
           (org.apache.kafka.clients.producer KafkaProducer ProducerRecord RecordMetadata)
           (org.apache.kafka.common TopicPartition)))

;; Jepsen numbers the partitions of all topics.
(def topics ["orders" "payments"])

(defn k->tp ^TopicPartition [k]
  (TopicPartition. (nth topics (mod k (count topics))) (int (quot k (count topics)))))

(defn tp->k [^TopicPartition tp]
  (+ (* (count topics) (.partition tp)) (.indexOf ^java.util.List topics (.topic tp))))

(defn common-config [test node]
  ;; Only this node, so that all of them get clients. The others are in its metadata.
  {"bootstrap.servers"                     (str node ":" (:port test))
   "request.timeout.ms"                    (int 3000)
   "reconnect.backoff.max.ms"              (int 1000)
   "socket.connection.setup.timeout.ms"    (int 500)
   "socket.connection.setup.timeout.max.ms" (int 1000)})

(defn open-producer [test node]
  (KafkaProducer. ^java.util.Map
                  (merge (common-config test node)
                         {"key.serializer"      "org.apache.kafka.common.serialization.LongSerializer"
                          "value.serializer"    "org.apache.kafka.common.serialization.LongSerializer"
                          "delivery.timeout.ms" (int 10000)
                          "max.block.ms"        (int 5000)
                          "linger.ms"           (int 0)
                          "acks"                (:acks test)
                          "enable.idempotence"  (= "all" (:acks test))
                          ;; Without idempotence no broker can recognize a repeated batch. So every duplicate is an error of the server.
                          "retries"             (int (if (= "all" (:acks test)) Integer/MAX_VALUE 0))})))

(defn open-consumer [test node group]
  (KafkaConsumer. ^java.util.Map
                  (merge (common-config test node)
                         {"key.deserializer"       "org.apache.kafka.common.serialization.LongDeserializer"
                          "value.deserializer"     "org.apache.kafka.common.serialization.LongDeserializer"
                          "default.api.timeout.ms" (int 5000)
                          "enable.auto.commit"     false
                          "session.timeout.ms"     (int 6000)
                          "heartbeat.interval.ms"  (int 1000)
                          "max.poll.interval.ms"   (int 20000)
                          "auto.offset.reset"      "earliest"}
                         (when group {"group.id" group}))))

(defn mop! [{:keys [^KafkaProducer producer ^KafkaConsumer consumer]} op [f k v]]
  (case f
    :send (let [tp  (k->tp k)
                ack ^RecordMetadata (.get (.send producer (ProducerRecord. (.topic tp) (Integer/valueOf (.partition tp)) nil (long v)))
                                          10 TimeUnit/SECONDS)]
            ;; A repeated batch can be confirmed without an offset.
            [:send k [(when (.hasOffset ack) (.offset ack)) v]])
    :poll (let [records (.poll consumer (Duration/ofMillis (:poll-ms op 100)))]
            [:poll (into (sorted-map)
                         (for [tp (.partitions records)]
                           [(tp->k tp) (mapv (fn [^ConsumerRecord r] [(.offset r) (.value r)]) (.records records tp))]))])))

(defn commit!
  "After the client has got the records. If this fails, others get them again."
  [^KafkaConsumer consumer op]
  (try (.commitSync consumer (Duration/ofMillis 3000))
       (assoc op :committed? true)
       (catch Exception e (assoc op :commit-error (.getSimpleName (class e))))))

(defrecord Client [producer consumer group]
  client/Client
  (open! [this test node]
    (let [group (when (pos? (:groups test)) (str "group-" (rand-int (:groups test))))]
      (assoc this :group group :producer (open-producer test node) :consumer (open-consumer test node group))))
  (setup! [_ _])
  (invoke! [this _ op]
    (case (:f op)
      :crash                  (assoc op :type :info)
      :debug-topic-partitions (assoc op :type :ok)
      :assign (try (let [tps (mapv k->tp (:value op))]
                     (.assign ^KafkaConsumer consumer tps)
                     (when (:seek-to-beginning? op) (.seekToBeginning ^KafkaConsumer consumer tps))
                     (assoc op :type :ok))
                   (catch RuntimeException e (assoc op :type :fail :error (str e))))
      :subscribe (try (.subscribe ^KafkaConsumer consumer ^java.util.Collection (distinct (map #(.topic (k->tp %)) (:value op))))
                      (assoc op :type :ok)
                      (catch RuntimeException e (assoc op :type :fail :error (str e))))
      (:poll :send :txn)
      (try (let [op (assoc op :type :ok :value (mapv #(mop! this op %) (:value op)))]
             (if (and (= :poll (:f op)) (seq (.subscription ^KafkaConsumer consumer)))
               (commit! consumer (assoc op :group group))
               op))
           (catch Exception e
             (let [cause (if (instance? ExecutionException e) (.getCause e) e)]
               ;; A record of a failed send may be stored nevertheless.
               (assoc op :type (if (= :poll (:f op)) :fail :info) :error [(.getSimpleName (class cause)) (.getMessage cause)]))))))
  (teardown! [_ _])
  (close! [_ _]
    (.close ^KafkaProducer producer (Duration/ofMillis 0))
    (try (.close ^KafkaConsumer consumer (Duration/ofMillis 0)) (catch RuntimeException _)))
  client/Reusable
  (reusable? [_ _] false))

(defn control! [test path]
  (.body (.send (HttpClient/newHttpClient)
                (.build (.POST (HttpRequest/newBuilder (URI/create (str (:control test) "/" path))) (HttpRequest$BodyPublishers/noBody)))
                (HttpResponse$BodyHandlers/ofString))))

(defrecord Nemesis []
  nemesis/Nemesis
  (setup! [this _] this)
  (invoke! [_ test op]
    (assoc op :value (control! test (case (:f op) :start (str "start/" (URLEncoder/encode ^String (:value op) "UTF-8")) :stop "stop"))))
  (teardown! [_ test] (control! test "stop"))
  nemesis/Reflection
  (fs [_] #{:start :stop}))

(defn ranks
  "The checker keeps an array that is as long as the highest offset. Ours begin with the day, so replace the offsets of every key by their
  rank among all that any client has seen. This keeps their order, duplicates and conflicts. Nothing here relies on gaps."
  [history]
  (let [mops      (fn [op] (when (#{:poll :send :txn} (:f op)) (filter vector? (:value op))))
        offsets   (fn [[f k v]] (case f
                                  :send (when (vector? v) [[k (first v)]])
                                  :poll (for [[k pairs] k, [offset _] pairs] [k offset])))
        by-key    (->> history (mapcat mops) (mapcat offsets) (filter second) distinct (group-by first))
        rank      (into {} (for [[k pairs] by-key, [i o] (map-indexed vector (sort (map second pairs)))] [[k o] i]))
        convert   (fn [[f k v :as mop]]
                    (case f
                      :send (if (and (vector? v) (first v)) [f k [(rank [k (first v)]) (second v)]] mop)
                      :poll (if k [f (into (sorted-map) (for [[k pairs] k] [k (mapv (fn [[o v]] [(rank [k o]) v]) pairs)]))] mop)))]
    (h/map (fn [op] (if (mops op) (assoc op :value (mapv convert (:value op))) op)) history)))

(defn strict
  "Jepsen only reports confirmed records that nobody has read in the end. Here this is an error: a consumer is stuck."
  [c]
  (reify checker/Checker
    (check [_ test history opts]
      (let [result (checker/check c test (ranks history) opts)
            unseen (into (sorted-map) (remove (comp zero? val) (:unseen (:unseen result))))]
        (cond-> (assoc result :never-read unseen)
          (seq unseen) (assoc :valid? false))))))

(defn groups
  "Jepsen allows that consumers skip records when their partitions change. But a group must get every record at least once: none below a record
  that it has got can be missing, and in the end it must have all. Records that it has got more than once are only counted."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [polls    (filter #(and (= :ok (:type %)) (= :poll (:f %))) history)
            records  (fn [ops] (for [op ops, [_ polled] (:value op), [k pairs] polled, [offset _] pairs] [k offset]))
            sent     (for [op history :when (and (= :ok (:type op)) (= :send (:f op))), [_ k v] (:value op) :when (and (vector? v) (first v))] [k (first v)])
            existing (group-by first (distinct (concat sent (records polls))))
            by-group (group-by :group (filter :group polls))
            results  (into {} (for [[group ops] by-group]
                                (let [all    (records ops)
                                      got    (set all)
                                      top    (reduce (fn [m [k o]] (assoc m k (max o (get m k -1)))) {} got)
                                      absent (for [[_ rs] existing, r rs :when (not (got r))] r)]
                                  [group {:records (count got) :repeated (- (count all) (count got))
                                          :commits (count (filter :committed? ops)) :failed-commits (frequencies (keep :commit-error ops))
                                          :skipped (vec (take 10 (filter (fn [[k o]] (< o (get top k -1))) absent)))
                                          :missing (count absent)}])))]
        {:valid? (and (= (:groups test) (count by-group)) (every? #(and (empty? (:skipped %)) (zero? (:missing %)) (< 100 (:commits %))) (vals results)))
         :groups results}))))

(defn finish-groups
  "Without faults, every group must get to the end."
  [opts]
  (gen/clients
   (gen/phases (gen/each-thread {:type :invoke :f :subscribe :value [0 1]})
               (->> (gen/repeat {:type :invoke :f :poll :value [[:poll]]}) (gen/stagger 1/100) (gen/time-limit 40)))))

(defn coverage
  "Did the run test anything? Confirmed sends and successful polls during faults, and how many faults."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [ok (fn [f] (count (filter #(and (= :ok (:type %)) (= f (:f %))) history)))
            faults (frequencies (keep #(when (and (= :nemesis (:process %)) (= :start (:f %)) (string? (:value %)) (str/includes? (:value %) " "))
                                         (first (str/split (:value %) #" "))) history))]
        {:valid? (and (< 100 (ok :send)) (< 100 (ok :poll))) :sends (ok :send) :polls (ok :poll)
         :records-polled (reduce + (for [op history :when (and (= :ok (:type op)) (= :poll (:f op))), [_ polled] (:value op), [_ pairs] polled] (count pairs)))
         :faults faults}))))

(defn faults [names]
  (when (seq names)
    (mapcat (fn [_] [(gen/sleep (+ 2 (rand-int 6))) {:type :info :f :start :value (rand-nth names)}
                     (gen/sleep (+ 3 (rand-int 15))) {:type :info :f :stop}])
            (range))))

(defn kafka-test [opts]
  (let [opts     (merge {:key-count 8 :max-writes-per-key 1000 :min-txn-length 1 :max-txn-length 1 :sub-via (if (pos? (:groups opts)) #{:subscribe} #{:assign}) :sub-p 1/64
                         :crash-clients? true :crash-client-interval 20 :ww-deps true} opts)
        workload (kafka/workload opts)]
    (merge tests/noop-test
           opts
           {:name      (str "kafkahouse acks=" (:acks opts) (when (pos? (:groups opts)) " groups") " " (str/join "," (:faults opts)))
            :ssh       {:dummy? true}
            :client    (map->Client {})
            :nemesis   (->Nemesis)
            :checker   (checker/compose (cond-> {:workload (strict (:checker workload)) :coverage (coverage) :exceptions (checker/unhandled-exceptions)}
                                          (pos? (:groups opts)) (assoc :groups (groups))))
            :generator (gen/phases
                        (->> (:generator workload)
                             (gen/stagger (/ (:rate opts)))
                             (gen/nemesis (faults (:faults opts)))
                             (gen/time-limit (:time-limit opts)))
                        (gen/nemesis {:type :info :f :stop})
                        (gen/sleep 5)
                        (when (pos? (:groups opts)) (finish-groups opts))
                        (gen/clients (gen/time-limit 120 (:final-generator workload))))})))

(defn -main [options]
  (let [results (:results (jepsen/run! (kafka-test (edn/read-string options))))]
    (pprint (update results :workload dissoc :unseen))
    (println "VALID" (:valid? results))
    (shutdown-agents)
    (System/exit (if (true? (:valid? results)) 0 1))))
