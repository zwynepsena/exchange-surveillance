package com.exchange.engine.bench;

/** Launcher for `mvn -Pjmh exec:exec@jmh`: passes -Dbench.args (space separated) to the JMH runner. */
public final class Bench {
    public static void main(String[] args) throws Exception {
        String joined = System.getProperty("bench.args", "").trim();
        org.openjdk.jmh.Main.main(joined.isEmpty() ? args : joined.split("\\s+"));
    }
}
