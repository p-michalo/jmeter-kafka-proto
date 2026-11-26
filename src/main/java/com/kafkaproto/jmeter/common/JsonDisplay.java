package com.kafkaproto.jmeter.common;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import java.util.Map;

/** Readable form of large messages: long string values (base64 images, NIST data) are shortened for display. */
public final class JsonDisplay {

    private static final Gson PRETTY = new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();

    private JsonDisplay() {
    }

    /**
     * @param maxStringChars string values longer than this are cut to this length plus a marker; 0 = no cutting
     * @return pretty-printed JSON; the input unchanged if it is not JSON
     */
    public static String shorten(String json, int maxStringChars) {
        if (json == null) {
            return "null";
        }
        JsonElement el;
        try {
            el = JsonParser.parseString(json);
        } catch (RuntimeException e) {
            return json;
        }
        return PRETTY.toJson(maxStringChars > 0 ? cut(el, maxStringChars) : el);
    }

    private static JsonElement cut(JsonElement el, int max) {
        if (el.isJsonObject()) {
            JsonObject o = new JsonObject();
            for (Map.Entry<String, JsonElement> en : el.getAsJsonObject().entrySet()) {
                o.add(en.getKey(), cut(en.getValue(), max));
            }
            return o;
        }
        if (el.isJsonArray()) {
            JsonArray a = new JsonArray();
            for (JsonElement x : el.getAsJsonArray()) {
                a.add(cut(x, max));
            }
            return a;
        }
        if (el.isJsonPrimitive() && el.getAsJsonPrimitive().isString()) {
            String s = el.getAsString();
            if (s.length() > max) {
                return new JsonPrimitive(s.substring(0, max) + "...[cut " + (s.length() - max) + " chars]");
            }
        }
        return el;
    }
}
