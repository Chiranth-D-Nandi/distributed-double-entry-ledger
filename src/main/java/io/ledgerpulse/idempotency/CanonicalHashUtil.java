package io.ledgerpulse.idempotency;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;

@Component
public class CanonicalHashUtil {

    private final ObjectMapper canonicalMapper;

    public CanonicalHashUtil(@Qualifier("canonicalObjectMapper") ObjectMapper canonicalMapper) {
        this.canonicalMapper = canonicalMapper;
    }

    public String sha256Hex(Object payload) {
        try {
            JsonNode tree = canonicalMapper.valueToTree(payload);
            JsonNode normalized = sortRecursively(tree);
            String canonicalJson = canonicalMapper.writeValueAsString(normalized);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonicalJson.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to canonicalize payload for hashing", e);
        }
    }

    private JsonNode sortRecursively(JsonNode node) {
        if (node == null || node.isNull()) {
            return node;
        }
        if (node.isObject()) {
            ObjectNode sorted = canonicalMapper.createObjectNode();
            List<String> fieldNames = new ArrayList<>();
            Iterator<String> it = node.fieldNames();
            while (it.hasNext()) {
                fieldNames.add(it.next());
            }
            Collections.sort(fieldNames);
            for (String field : fieldNames) {
                sorted.set(field, sortRecursively(node.get(field)));
            }
            return sorted;
        }
        if (node.isArray()) {
            ArrayNode arr = canonicalMapper.createArrayNode();
            for (JsonNode child : node) {
                arr.add(sortRecursively(child));
            }
            return arr;
        }
        return node;
    }
}
