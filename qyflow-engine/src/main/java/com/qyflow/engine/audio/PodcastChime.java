package com.qyflow.engine.audio;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/** A deterministic short, warm podcast cue for offline workflows. */
public final class PodcastChime {
    private static final int RATE = 22050;
    private static final double[] NOTES = {261.63, 329.63, 392.00, 523.25, 440.00, 392.00, 329.63, 261.63};
    private PodcastChime() {}

    public static byte[] generate(String text, double speed) {
        double seconds = Math.clamp((2.2 + text.codePointCount(0, text.length()) / 100.0) / speed, 2.0, 4.0);
        int samples = (int) (seconds * RATE);
        ByteBuffer wav = ByteBuffer.allocate(44 + samples * 2).order(ByteOrder.LITTLE_ENDIAN);
        wav.put("RIFF".getBytes(StandardCharsets.US_ASCII)).putInt(36 + samples * 2);
        wav.put("WAVEfmt ".getBytes(StandardCharsets.US_ASCII)).putInt(16).putShort((short) 1).putShort((short) 1);
        wav.putInt(RATE).putInt(RATE * 2).putShort((short) 2).putShort((short) 16);
        wav.put("data".getBytes(StandardCharsets.US_ASCII)).putInt(samples * 2);
        double beat = 0.42 / speed;
        for (int sample = 0; sample < samples; sample++) {
            double t = (double) sample / RATE;
            int note = (int) (t / beat);
            double phase = t % beat;
            double envelope = Math.min(1, phase / 0.035) * Math.exp(-4.5 * phase / beat);
            double frequency = NOTES[note % NOTES.length];
            double melody = Math.sin(2 * Math.PI * frequency * t) + 0.24 * Math.sin(4 * Math.PI * frequency * t);
            double chord = Math.sin(2 * Math.PI * 130.815 * t) + 0.6 * Math.sin(2 * Math.PI * 196 * t);
            double fade = Math.min(1, t / 0.08) * Math.min(1, (seconds - t) / 0.25);
            wav.putShort((short) (fade * (0.32 * envelope * melody + 0.085 * chord) * Short.MAX_VALUE));
        }
        return wav.array();
    }
}
