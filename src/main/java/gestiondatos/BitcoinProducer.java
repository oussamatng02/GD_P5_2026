package gestiondatos;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.json.JSONObject;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

public class BitcoinProducer {

    private static final String TOPIC = "bitcoin-stats";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private static final String BINANCE_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT";
    private static final String MEMPOOL_URL = "https://mempool.space/api/v1/mining/hashrate/24h";

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.put("acks", "all");
        props.put("retries", 0);
        props.put("batch.size", 16384);
        props.put("linger.ms", 1);
        props.put("buffer.memory", 33554432);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<>(props);
        OkHttpClient httpClient = new OkHttpClient();

        System.out.println("BitcoinProducer arrancado. Publicando en el topic: " + TOPIC);

        try {
            while (true) {
                try {
                    double priceUsd = fetchBitcoinPrice(httpClient);
                    double hashRate = fetchHashRate(httpClient);
                    long timestamp = System.currentTimeMillis();

                    String message = timestamp + ";" + priceUsd + ";" + hashRate;

                    producer.send(new ProducerRecord<>(TOPIC, "bitcoin", message));
                    System.out.println("Enviado -> " + message);

                } catch (Exception e) {
                    System.err.println("Error en la iteracion: " + e.getMessage());
                }

                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            producer.close();
        }
    }

    /**
     * Llama a Binance y devuelve el precio de BTC en USDT (aprox USD).
     */
    private static double fetchBitcoinPrice(OkHttpClient client) throws Exception {
        Request request = new Request.Builder().url(BINANCE_URL).build();
        try (Response response = client.newCall(request).execute()) {
            if (!response.isSuccessful() || response.body() == null) {
                throw new RuntimeException("Error en Binance: " + response.code());
            }
            String body = response.body().string();
            JSONObject json = new JSONObject(body);
            return json.getDouble("price");
        }
    }

    /**
     * Llama a Mempool.space y devuelve el hash rate medio de las ultimas 24h en H/s.
     */
    private static double fetchHashRate(OkHttpClient client) throws Exception {
        Request request = new Request.Builder().url(MEMPOOL_URL).build();
        try (Response response = client.newCall(request).execute()) {
            if (!response.isSuccessful() || response.body() == null) {
                throw new RuntimeException("Error en Mempool.space: " + response.code());
            }
            String body = response.body().string();
            JSONObject json = new JSONObject(body);
            return json.getJSONArray("hashrates").getJSONObject(0).getDouble("avgHashrate");
        }
    }
}