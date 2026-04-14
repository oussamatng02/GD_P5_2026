package gestiondatos;

import java.awt.BorderLayout;
import java.awt.Color;
import java.time.Duration;
import java.util.Collections;
import java.util.Date;
import java.util.Properties;

import javax.swing.JFrame;
import javax.swing.SwingUtilities;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.jfree.chart.ChartFactory;
import org.jfree.chart.ChartPanel;
import org.jfree.chart.JFreeChart;
import org.jfree.chart.axis.NumberAxis;
import org.jfree.chart.plot.XYPlot;
import org.jfree.chart.renderer.xy.XYLineAndShapeRenderer;
import org.jfree.data.time.Millisecond;
import org.jfree.data.time.TimeSeries;
import org.jfree.data.time.TimeSeriesCollection;

public class BitcoinConsumer extends JFrame {

    private static final String TOPIC = "bitcoin-stats";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final int MAX_ITEMS = 10000;

    private final TimeSeries priceSeries;
    private final TimeSeries hashRateSeries;

    public BitcoinConsumer() {
        super("Bitcoin Price vs Hash Rate");

        // Series temporales con maximo de 10.000 medidas
        priceSeries = new TimeSeries("Bitcoin Price");
        priceSeries.setMaximumItemCount(MAX_ITEMS);

        hashRateSeries = new TimeSeries("Hash Rate");
        hashRateSeries.setMaximumItemCount(MAX_ITEMS);

        // Dataset para el precio (eje Y izquierdo)
        TimeSeriesCollection priceDataset = new TimeSeriesCollection(priceSeries);

        // Dataset para el hash rate (eje Y derecho)
        TimeSeriesCollection hashRateDataset = new TimeSeriesCollection(hashRateSeries);

        // Creamos la grafica con la serie del precio
        JFreeChart chart = ChartFactory.createTimeSeriesChart(
                "Bitcoin Price vs Hash Rate Evolution",
                "Time",
                "BitCoin (USD)",
                priceDataset,
                true,
                true,
                false
        );

        XYPlot plot = chart.getXYPlot();

        // Renderer de la serie 0 (precio) en rojo
        XYLineAndShapeRenderer priceRenderer = new XYLineAndShapeRenderer(true, false);
        priceRenderer.setSeriesPaint(0, Color.RED);
        plot.setRenderer(0, priceRenderer);

        // Anadimos el segundo eje Y (derecho) para el hash rate
        NumberAxis hashRateAxis = new NumberAxis("Hash Rate");
        hashRateAxis.setAutoRangeIncludesZero(false);
        plot.setRangeAxis(1, hashRateAxis);
        plot.setDataset(1, hashRateDataset);
        plot.mapDatasetToRangeAxis(1, 1);

        // Renderer de la serie 1 (hash rate) en azul
        XYLineAndShapeRenderer hashRateRenderer = new XYLineAndShapeRenderer(true, false);
        hashRateRenderer.setSeriesPaint(0, Color.BLUE);
        plot.setRenderer(1, hashRateRenderer);

        // Panel con la grafica
        ChartPanel chartPanel = new ChartPanel(chart);
        chartPanel.setPreferredSize(new java.awt.Dimension(900, 500));
        setContentPane(chartPanel);
    }

    /**
     * Anade un punto nuevo a cada serie. Se llama desde el hilo consumidor,
     * pero actualizamos la UI a traves de SwingUtilities.invokeLater para
     * no tocar Swing desde un hilo que no sea el EDT.
     */
    public void addDataPoint(long timestamp, double price, double hashRate) {
        SwingUtilities.invokeLater(() -> {
            Millisecond ms = new Millisecond(new Date(timestamp));
            priceSeries.addOrUpdate(ms, price);
            hashRateSeries.addOrUpdate(ms, hashRate);
        });
    }

    public static void main(String[] args) {

        // 1. Creamos la ventana con la grafica en el EDT
        BitcoinConsumer frame = new BitcoinConsumer();
        SwingUtilities.invokeLater(() -> {
            frame.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
            frame.pack();
            frame.setLocationRelativeTo(null);
            frame.setVisible(true);
        });

        // 2. Configuramos el Consumer de Kafka
        Properties props = new Properties();
        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.put("group.id", "bitcoin-consumer-group");
        props.put("enable.auto.commit", "true");
        props.put("auto.commit.interval.ms", "1000");
        props.put("auto.offset.reset", "latest");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));
            System.out.println("BitcoinConsumer suscrito al topic: " + TOPIC);

            // 3. Bucle infinito de consumo
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // Mensaje con formato "timestamp;precio;hashRate"
                        String[] parts = record.value().split(";");
                        long timestamp = Long.parseLong(parts[0]);
                        double price = Double.parseDouble(parts[1]);
                        double hashRate = Double.parseDouble(parts[2]);

                        System.out.println("Recibido -> precio=" + price + " hashRate=" + hashRate);
                        frame.addDataPoint(timestamp, price, hashRate);
                    } catch (Exception e) {
                        System.err.println("Error procesando mensaje: " + record.value() + " -> " + e.getMessage());
                    }
                }
            }
        }
    }
}