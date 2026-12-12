package com.dhruv.velocecache.ai;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;

import java.io.IOException;
import java.nio.LongBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public final class OnnxMiniLmEmbedder implements TextEmbedder {
    private static final int DIMENSIONS = 384;
    private static final int MAX_TOKENS = 128;
    private static final Pattern WORDPIECES = Pattern.compile("[\\p{L}\\p{N}]+|[^\\s\\p{L}\\p{N}]");

    private final OrtEnvironment environment;
    private final OrtSession session;
    private final Map<String, Long> vocabulary;
    private final Set<String> inputNames;

    public OnnxMiniLmEmbedder(Path modelPath, Path vocabularyPath) throws IOException {
        vocabulary = loadVocabulary(vocabularyPath);
        environment = OrtEnvironment.getEnvironment();
        try (OrtSession.SessionOptions options = new OrtSession.SessionOptions()) {
            session = environment.createSession(modelPath.toString(), options);
        } catch (OrtException exception) {
            throw new IOException("Unable to load ONNX model: " + modelPath, exception);
        }
        inputNames = Set.copyOf(session.getInputNames());
        if (!inputNames.contains("input_ids") || !inputNames.contains("attention_mask")) {
            try {
                session.close();
            } catch (OrtException exception) {
                throw new IOException("Unable to close incompatible ONNX model", exception);
            }
            throw new IOException("ONNX model must accept input_ids and attention_mask");
        }
    }

    @Override
    public int dimensions() {
        return DIMENSIONS;
    }

    @Override
    public float[] embed(String text) {
        if (text == null) throw new IllegalArgumentException("text cannot be null");
        long[] ids = tokenize(text);
        long[] mask = new long[ids.length];
        java.util.Arrays.fill(mask, 1L);
        try (OnnxTensor idsTensor = OnnxTensor.createTensor(environment, LongBuffer.wrap(ids),
                    new long[]{1, ids.length});
             OnnxTensor maskTensor = OnnxTensor.createTensor(environment, LongBuffer.wrap(mask),
                    new long[]{1, mask.length})) {
            Map<String, OnnxTensor> inputs = new HashMap<>();
            inputs.put("input_ids", idsTensor);
            inputs.put("attention_mask", maskTensor);
            if (inputNames.contains("token_type_ids")) {
                long[] types = new long[ids.length];
                inputs.put("token_type_ids", OnnxTensor.createTensor(
                        environment, LongBuffer.wrap(types), new long[]{1, types.length}));
            }
            try (OrtSession.Result result = session.run(inputs)) {
                Object output = result.get(0).getValue();
                float[] pooled = meanPool(output, mask);
                return VectorMath.normalize(pooled);
            } finally {
                OnnxTensor tokenTypes = inputs.get("token_type_ids");
                if (tokenTypes != null) tokenTypes.close();
            }
        } catch (OrtException exception) {
            throw new AiException("ONNX embedding inference failed", exception);
        }
    }

    private long[] tokenize(String text) {
        List<Long> tokens = new ArrayList<>();
        tokens.add(tokenId("[CLS]", 101L));
        var matcher = WORDPIECES.matcher(text.toLowerCase(java.util.Locale.ROOT));
        while (matcher.find() && tokens.size() < MAX_TOKENS - 1) {
            List<Long> pieces = wordPiece(matcher.group());
            for (long piece : pieces) {
                if (tokens.size() >= MAX_TOKENS - 1) break;
                tokens.add(piece);
            }
        }
        tokens.add(tokenId("[SEP]", 102L));
        long[] result = new long[tokens.size()];
        for (int i = 0; i < result.length; i++) result[i] = tokens.get(i);
        return result;
    }

    private List<Long> wordPiece(String word) {
        Long direct = vocabulary.get(word);
        if (direct != null) return List.of(direct);
        List<Long> pieces = new ArrayList<>();
        int start = 0;
        while (start < word.length()) {
            int end = word.length();
            Long id = null;
            while (start < end) {
                String piece = (start == 0 ? "" : "##") + word.substring(start, end);
                id = vocabulary.get(piece);
                if (id != null) break;
                end--;
            }
            if (id == null) return List.of(tokenId("[UNK]", 100L));
            pieces.add(id);
            start = end;
        }
        return pieces;
    }

    private long tokenId(String token, long fallback) {
        return vocabulary.getOrDefault(token, fallback);
    }

    private static float[] meanPool(Object output, long[] attentionMask) {
        if (!(output instanceof float[][][] values) || values.length == 0) {
            throw new AiException("ONNX model output must have shape [1, sequence, dimensions]", null);
        }
        float[] pooled = new float[DIMENSIONS];
        int sequenceLength = Math.min(values[0].length, attentionMask.length);
        int count = 0;
        for (int token = 0; token < sequenceLength; token++) {
            if (attentionMask[token] == 0L) continue;
            if (values[0][token].length != DIMENSIONS) {
                throw new AiException("ONNX model output dimension must be " + DIMENSIONS, null);
            }
            for (int dimension = 0; dimension < DIMENSIONS; dimension++) {
                pooled[dimension] += values[0][token][dimension];
            }
            count++;
        }
        if (count > 0) {
            for (int dimension = 0; dimension < DIMENSIONS; dimension++) pooled[dimension] /= count;
        }
        return pooled;
    }

    private static Map<String, Long> loadVocabulary(Path path) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("WordPiece vocabulary not found: " + path);
        List<String> tokens = Files.readAllLines(path, StandardCharsets.UTF_8);
        Map<String, Long> ids = new HashMap<>(tokens.size());
        for (int i = 0; i < tokens.size(); i++) ids.putIfAbsent(tokens.get(i), (long) i);
        return Map.copyOf(ids);
    }

    @Override
    public void close() {
        try {
            session.close();
        } catch (OrtException exception) {
            throw new AiException("Unable to close ONNX session", exception);
        }
    }
}
