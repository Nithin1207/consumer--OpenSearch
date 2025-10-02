package com.pratice.demo;

import com.google.gson.JsonParser;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.DefaultConnectionKeepAliveStrategy;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.xcontent.XContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import java.util.*;
import org.springframework.boot.SpringApplication;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;

class ServerConnection {
	String connString = "https://NvozfhC2B7:wEVB9KQzULeN7s6T8@sellmycarsearch-1470953900.us-east-1.bonsaisearch.net:443";

	URI uri = URI.create(connString);
	String user = uri.getUserInfo();
	List<String> userData = Arrays.asList(user.split(":"));

	RestHighLevelClient restHighLevelClient;

	public RestHighLevelClient restClient() {

		CredentialsProvider serverCredentials = new BasicCredentialsProvider();
		serverCredentials.setCredentials(AuthScope.ANY,
				new UsernamePasswordCredentials(userData.get(0), userData.get(1)));

		restHighLevelClient = new RestHighLevelClient(
				RestClient.builder(new HttpHost(uri.getHost(), uri.getPort(), uri.getScheme()))
						.setHttpClientConfigCallback(
								httpAsyncClientBuilder -> httpAsyncClientBuilder
										.setDefaultCredentialsProvider(serverCredentials)
										.setKeepAliveStrategy(new DefaultConnectionKeepAliveStrategy())));

		return restHighLevelClient;

	}

}

class Consumer {
	public KafkaConsumer<String, String> consumerConfig() {

		String localhost = "localhost:9092";
		Properties properties = new Properties();
		properties.setProperty("bootstrap.servers", localhost);
		properties.setProperty("value.deserializer", StringDeserializer.class.getName());
		properties.setProperty("key.deserializer", StringDeserializer.class.getName());
		properties.setProperty("group.id", "opesearch-consumer");
		properties.setProperty("auto.offset.reset", "latest");

		return new KafkaConsumer<>(properties);

	}
}

@SpringBootApplication
public class DemoApplication {
	public static void main(String[] args) throws IOException {
		SpringApplication.run(DemoApplication.class, args);
		ServerConnection connection = new ServerConnection();
		RestHighLevelClient openSearchServer = connection.restClient();

		Consumer consumer = new Consumer();
		KafkaConsumer<String, String> kafkaConsumer = consumer.consumerConfig();
		kafkaConsumer.subscribe(Collections.singletonList("postData"));

		CreateIndexRequest indexRequest = new CreateIndexRequest("postinfo");

		boolean indexExists = openSearchServer
				.indices()
				.exists(new GetIndexRequest("postinfo"), RequestOptions.DEFAULT);

		if (!indexExists) {
			openSearchServer.indices().create(indexRequest, RequestOptions.DEFAULT);

		} else {
			System.out.println("Index already exists in opensearch");
		}
		try {

			while (true) {
				ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(1000));

				for (ConsumerRecord<String, String> record : records) {
					System.out.println("KEY :" + record.key() + "VALUE :" + record.value());

					IndexRequest request = new IndexRequest("postinfo").source(record.value(), XContentType.JSON);
					IndexResponse response = openSearchServer.index(request, RequestOptions.DEFAULT);
					System.out.println("Indexed document ID: " + response.getId());
				}

			}
		} catch (Exception e) {
			System.out.println(e);
		} finally {
			kafkaConsumer.close();
			openSearchServer.close();
		}
	}
}
