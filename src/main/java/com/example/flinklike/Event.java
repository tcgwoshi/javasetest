package com.example.flinklike;

public class Event {
    private final String user;
    private final String url;
    private final long timestamp;

    public Event(String user, String url, long timestamp) {
        this.user = user;
        this.url = url;
        this.timestamp = timestamp;
    }

    public String getUser() {
        return user;
    }

    public String getUrl() {
        return url;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "Event{"
                + "user='" + user + '\''
                + ", url='" + url + '\''
                + ", timestamp=" + timestamp
                + '}';
    }
}
