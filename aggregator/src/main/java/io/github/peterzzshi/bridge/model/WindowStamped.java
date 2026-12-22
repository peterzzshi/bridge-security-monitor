package io.github.peterzzshi.bridge.model;

/** Implemented by accumulators that report which window produced them. */
public interface WindowStamped {

  void setWindowEnd(long windowEnd);

  void setWindowStart(long windowStart);
}
