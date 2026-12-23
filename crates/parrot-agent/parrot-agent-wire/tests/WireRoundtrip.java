import com.google.gson.*;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
class WireRoundtrip {
    public static void main(String[] args) {
        var envelope = JsonParser.parseReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).getAsJsonObject();
        if (envelope.get("version").getAsInt()!=1 || !envelope.getAsJsonObject("metadata").getAsJsonObject("trace_id").get("Text").getAsString().equals("tr"))
            throw new IllegalArgumentException("wire version or trace mismatch");
        var parts = envelope.getAsJsonObject("payload").getAsJsonArray("parts");
        String[] tags = {"Text","Image","Audio","Video","File"};
        if (parts.size()!=tags.length) throw new IllegalArgumentException("bad part count");
        for (int i=0;i<tags.length;i++) {
            var part = parts.get(i).getAsJsonObject().getAsJsonObject(tags[i]);
            if (i>0 && part.getAsJsonObject("media").getAsJsonObject("source").getAsJsonArray("Inline").get(2).getAsInt()!=255)
                throw new IllegalArgumentException("media mismatch");
        }
        envelope.addProperty("request_id","reply");
        System.out.println(envelope);
    }
}
