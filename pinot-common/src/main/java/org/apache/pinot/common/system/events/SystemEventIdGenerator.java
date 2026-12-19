package org.apache.pinot.common.system.events;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;


//model based on BrokerRequestIdGenerator
public class SystemEventIdGenerator {
  private static final long OFFSET = 1_000_000_000L;
  private final long _base;
  private final AtomicLong _incrementingId = new AtomicLong(0);

  public SystemEventIdGenerator() {
    _base = ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE) * OFFSET;
  }

  public long get() {
    long normalized = (_incrementingId.getAndIncrement() & Long.MAX_VALUE) % OFFSET;
    return _base + normalized;
  }

}
