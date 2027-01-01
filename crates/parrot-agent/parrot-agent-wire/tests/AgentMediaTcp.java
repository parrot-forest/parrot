import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Small dependency-free JVM Agent Wire MediaRef consumer used by the TCP gate. */
class AgentMediaTcp {
    private static final int MAX_FRAME = 8 * 1024 * 1024;

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("usage: AgentMediaTcp PORT");
        try (Socket socket = new Socket("127.0.0.1", Integer.parseInt(args[0]))) {
            var input = new DataInputStream(socket.getInputStream());
            var output = new DataOutputStream(socket.getOutputStream());
            int size = input.readInt();
            if (size <= 0 || size > MAX_FRAME) throw new IllegalArgumentException("invalid frame size");
            byte[] bytes = input.readNBytes(size);
            if (bytes.length != size) throw new IllegalArgumentException("short frame");
            @SuppressWarnings("unchecked") var envelope = (Map<String, Object>) new Json(
                    new String(bytes, StandardCharsets.UTF_8)).parse();
            consume(envelope);
            envelope.put("request_id", "reply-jvm");
            map(envelope, "metadata").put("consumer", Map.of("Text", "jvm"));
            byte[] response = Json.write(envelope).getBytes(StandardCharsets.UTF_8);
            output.writeInt(response.length);
            output.write(response);
            output.flush();
        }
    }

    private static void consume(Map<String, Object> envelope) {
        if (((Number) envelope.get("version")).intValue() != 1 || !"message".equals(envelope.get("kind")))
            throw new IllegalArgumentException("unsupported Agent Wire envelope");
        var parts = list(map(envelope, "payload").get("parts"));
        Map<String, Object> image = null;
        for (Object item : parts) {
            if (item instanceof Map<?, ?> raw && raw.get("Image") instanceof Map<?, ?> value) {
                @SuppressWarnings("unchecked") var candidate = (Map<String, Object>) value;
                image = candidate;
                break;
            }
        }
        if (image == null) throw new IllegalArgumentException("message has no image MediaRef");
        var media = map(image, "media");
        var claim = map(map(envelope, "metadata"), "media_authorization");
        if (!claim.keySet().equals(java.util.Set.of("Text"))) throw new IllegalArgumentException("missing claim");
        @SuppressWarnings("unchecked") var document = (Map<String, Object>) new Json((String) claim.get("Text")).parse();
        if (!media.equals(map(document, "media_ref"))) throw new IllegalArgumentException("claim does not bind MediaRef");
        validate(document);
    }

    private static void validate(Map<String, Object> document) {
        if (!"parrot-agent-media-auth-v1".equals(document.get("format"))
                || !Boolean.TRUE.equals(document.get("frozen"))
                || ((Number) document.get("schema_version")).intValue() != 1
                || !"tenant-a".equals(document.get("tenant_id"))) throw new IllegalArgumentException("bad authorization header");
        var media = map(document, "media_ref");
        var source = map(media, "source");
        var reference = map(source, "Reference");
        if (!"memory:tenant-a".equals(reference.get("namespace")) || !"asset-42".equals(reference.get("key")))
            throw new IllegalArgumentException("media namespace denied");
        if (!"image/png".equals(media.get("media_type")) || ((Number) media.get("size_bytes")).longValue() != 3
                || ((Number) media.get("width")).intValue() != 1 || ((Number) media.get("height")).intValue() != 1
                || !"v3".equals(media.get("version"))
                || ((Number) media.get("expires_at_ms")).longValue() <= 4_102_444_799_999L)
            throw new IllegalArgumentException("media bounds denied");
        var checksum = list(media.get("checksum"));
        if (checksum.size() != 32) throw new IllegalArgumentException("checksum denied");
        var auth = map(document, "authorization");
        if (!"tenant-a".equals(auth.get("tenant_id")) || !"v3".equals(auth.get("version"))
                || !"3".equals(auth.get("size_bytes")) || !"4102444800000".equals(auth.get("expires_at_ms"))
                || !"26a66b061e8f48f39927c312f25293959729eee95978e2892d49d3512a5cc092".equals(auth.get("checksum_sha256")))
            throw new IllegalArgumentException("authorization bounds denied");
    }

    @SuppressWarnings("unchecked") private static Map<String, Object> map(Object value, String key) {
        if (!(value instanceof Map<?, ?> raw) || !(raw.get(key) instanceof Map<?, ?> child))
            throw new IllegalArgumentException("missing object " + key);
        return (Map<String, Object>) child;
    }
    @SuppressWarnings("unchecked") private static List<Object> list(Object value) {
        if (!(value instanceof List<?> raw)) throw new IllegalArgumentException("missing array");
        return (List<Object>) raw;
    }

    private static final class Json {
        private final String input; private int offset;
        Json(String input) { this.input = input; }
        Object parse() { Object value = value(); skip(); if (offset != input.length()) throw error("trailing JSON"); return value; }
        private Object value() { skip(); if (offset >= input.length()) throw error("value"); char c = input.charAt(offset++);
            return switch (c) { case '"' -> string(); case '{' -> object(); case '[' -> array(); case 't' -> literal("rue", Boolean.TRUE); case 'f' -> literal("alse", Boolean.FALSE); case 'n' -> literal("ull", null); default -> number(c); }; }
        private Map<String,Object> object() { var result = new LinkedHashMap<String,Object>(); skip(); if (take('}')) return result; while (true) { skip(); if (next() != '"') throw error("key"); offset++; String key = string(); skip(); expect(':'); result.put(key, value()); skip(); if (take('}')) return result; expect(','); } }
        private List<Object> array() { var result = new ArrayList<Object>(); skip(); if (take(']')) return result; while (true) { result.add(value()); skip(); if (take(']')) return result; expect(','); } }
        private String string() { var result = new StringBuilder(); while (offset < input.length()) { char c = input.charAt(offset++); if (c == '"') return result.toString(); if (c == '\\') { if (offset >= input.length()) throw error("escape"); char e = input.charAt(offset++); result.append(switch (e) { case '"', '\\', '/' -> e; case 'b' -> '\b'; case 'f' -> '\f'; case 'n' -> '\n'; case 'r' -> '\r'; case 't' -> '\t'; default -> throw error("escape"); }); } else result.append(c); } throw error("string"); }
        private Object literal(String suffix, Object value) { if (!input.startsWith(suffix, offset)) throw error("literal"); offset += suffix.length(); return value; }
        private Number number(char first) { int start = offset - 1; while (offset < input.length() && "-+.0123456789eE".indexOf(input.charAt(offset)) >= 0) offset++; String text = input.substring(start, offset); return text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0 ? Double.valueOf(text) : Long.valueOf(text); }
        private void skip() { while (offset < input.length() && Character.isWhitespace(input.charAt(offset))) offset++; }
        private char next() { if (offset >= input.length()) throw error("end"); return input.charAt(offset); }
        private boolean take(char c) { if (offset < input.length() && input.charAt(offset) == c) { offset++; return true; } return false; }
        private void expect(char c) { if (offset >= input.length() || input.charAt(offset++) != c) throw error("expected " + c); }
        private IllegalArgumentException error(String text) { return new IllegalArgumentException(text + " at " + offset); }
        static String write(Object value) { if (value == null) return "null"; if (value instanceof String s) return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""; if (value instanceof Double d && Double.isFinite(d) && d == Math.rint(d)) return Long.toString(d.longValue()); if (value instanceof Number || value instanceof Boolean) return value.toString(); if (value instanceof List<?> l) return l.stream().map(Json::write).collect(java.util.stream.Collectors.joining(",", "[", "]")); if (value instanceof Map<?,?> m) return m.entrySet().stream().map(e -> write(String.valueOf(e.getKey())) + ":" + write(e.getValue())).collect(java.util.stream.Collectors.joining(",", "{", "}")); throw new IllegalArgumentException("unsupported JSON"); }
    }
}
