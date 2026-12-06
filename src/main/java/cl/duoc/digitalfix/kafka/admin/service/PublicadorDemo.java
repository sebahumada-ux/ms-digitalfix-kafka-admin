package cl.duoc.digitalfix.kafka.admin.service;

import cl.duoc.digitalfix.kafka.admin.dto.OrdenEvento;
import cl.duoc.digitalfix.kafka.admin.dto.OrdenEventoRequest;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.HashMap;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class PublicadorDemo {
    private static final Set<String> ESTADOS = Set.of("CREADA", "ASIGNADA", "EN_DESPLAZAMIENTO",
            "EN_EJECUCION", "CERRADA", "CANCELADA");
    private final KafkaTemplate<String,OrdenEvento> kafka;
    private final String topico;

    public PublicadorDemo(KafkaTemplate<String,OrdenEvento> kafka,
                          @Value("${app.kafka.topics.workorders}") String topico) {
        this.kafka = kafka;
        this.topico = topico;
    }

    public Map<String,Object> enviar(OrdenEventoRequest request) throws Exception {
        String estado = request.estado().trim().toUpperCase();
        if (!ESTADOS.contains(estado)) throw new IllegalArgumentException("Estado no vÃ¡lido: " + estado);
        if (request.tecnicoId() != null && request.tecnicoId() <= 0)
            throw new IllegalArgumentException("tecnicoId debe ser positivo");
        OrdenEvento evento = new OrdenEvento(UUID.randomUUID().toString(), request.workOrderId(),
                request.clienteId(), estado, request.tecnicoId(), Instant.now().toString());
        return publicar(String.valueOf(request.workOrderId()), evento);
    }

    public Map<String,Object> enviarMalformado() throws Exception {
        var config = new HashMap<>(kafka.getProducerFactory().getConfigurationProperties());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var raw = new KafkaProducer<String,String>(config)) {
            var meta = raw.send(new ProducerRecord<>(topico, "demo-error", "{esto no es json}"))
                    .get(15, TimeUnit.SECONDS);
            return resultado(meta, "demo-error");
        }
    }

    private Map<String,Object> publicar(String clave, OrdenEvento evento) throws Exception {
        RecordMetadata meta = kafka.send(topico, clave, evento).get(15, TimeUnit.SECONDS).getRecordMetadata();
        return resultado(meta, clave);
    }

    private Map<String,Object> resultado(RecordMetadata meta, String clave) {
        return Map.of("topico", meta.topic(), "particion", meta.partition(), "offset", meta.offset(),
                "clave", clave, "mensaje", "Evento aceptado por Kafka");
    }
}
