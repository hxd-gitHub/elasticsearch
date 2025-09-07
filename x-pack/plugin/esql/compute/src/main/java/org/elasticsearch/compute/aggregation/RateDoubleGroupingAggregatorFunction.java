/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.PriorityQueue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.DoubleArray;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.ObjectArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.List;

public final class RateDoubleGroupingAggregatorFunction implements GroupingAggregatorFunction {

    public static final class FunctionSupplier implements AggregatorFunctionSupplier {
        public FunctionSupplier() {

        }

        @Override
        public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
            return RateDoubleGroupingAggregatorFunction.intermediateStateDesc();
        }

        @Override
        public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public RateDoubleGroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
            return RateDoubleGroupingAggregatorFunction.create(channels, driverContext);
        }

        @Override
        public String describe() {
            return "rate of doubles";
        }
    }

    private final List<Integer> channels;

    private final DriverContext driverContext;
    private ObjectArray<Buffer> buffers;
    private final OldRateDoubleAggregator.DoubleRateGroupingState oldState;
    private final OldRateDoubleGroupingAggregatorFunction oldRate;

    public RateDoubleGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        this.channels = channels;
        this.driverContext = driverContext;
        this.buffers = driverContext.bigArrays().newObjectArray(256);
        this.oldState = new OldRateDoubleAggregator.DoubleRateGroupingState(driverContext.bigArrays(), driverContext.breaker());
        this.oldRate = new OldRateDoubleGroupingAggregatorFunction(channels, oldState, driverContext);
    }

    public static RateDoubleGroupingAggregatorFunction create(List<Integer> channels, DriverContext driverContext) {
        return new RateDoubleGroupingAggregatorFunction(channels, driverContext);
    }

    public static List<IntermediateStateDesc> intermediateStateDesc() {
        return OldRateDoubleGroupingAggregatorFunction.intermediateStateDesc();
    }

    @Override
    public int intermediateBlockCount() {
        return intermediateStateDesc().size();
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        DoubleBlock valuesBlock = page.getBlock(channels.get(0));
        LongBlock timestampsBlock = page.getBlock(channels.get(1));
        LongVector timestampsVector = timestampsBlock.asVector();
        if (timestampsVector == null) {
            throw new IllegalStateException("expected timestamp vector in time-series aggregation");
        }
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                throw new IllegalStateException("expected a vector for groupIds in time-series aggregation");
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                throw new IllegalStateException("expected a vector for groupIds in time-series aggregation");
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                DoubleVector valuesVector = valuesBlock.asVector();
                if (valuesVector != null) {
                    addRawInput(positionOffset, groupIds, valuesVector, timestampsVector);
                } else {
                    addRawInput(positionOffset, groupIds, valuesBlock, timestampsVector);
                }
            }

            @Override
            public void close() {

            }
        };
    }

    private void addRawInput(int positionOffset, IntVector groups, DoubleBlock valueBlock, LongVector timestampVector) {
        int positionCount = groups.getPositionCount();
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            Buffer state = getBuffer(groupId, positionCount, timestampVector.getLong(0));
            for (int i = 0; i < positionCount; i++) {
                int valuePosition = positionOffset + i;
                if (valueBlock.isNull(valuePosition) == false) {
                    state.appendOneValue(timestampVector.getLong(valuePosition), valueBlock.getDouble(valuePosition));
                }
            }
        } else {
            int lastGroup = -1;
            Buffer buffer = null;
            for (int p = 0; p < positionCount; p++) {
                if (valueBlock.isNull(p) == false) {
                    continue;
                }
                int valuePosition = positionOffset + p;
                long timestamp = timestampVector.getLong(valuePosition);
                int groupId = groups.getInt(p);
                if (lastGroup != groupId) {
                    buffer = getBuffer(groupId, positionCount - p, timestamp);
                    lastGroup = groupId;
                }
                buffer.appendOneValue(timestamp, valueBlock.getDouble(valuePosition));
            }
        }
    }

    private void addRawInput(int positionOffset, IntVector groups, DoubleVector valueBlock, LongVector timestampVector) {
        int positionCount = groups.getPositionCount();
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            Buffer state = getBuffer(groupId, positionCount, timestampVector.getLong(0));
            for (int i = 0; i < positionCount; i++) {
                int valuePosition = positionOffset + i;
                state.appendOneValue(timestampVector.getLong(valuePosition), valueBlock.getDouble(valuePosition));
            }
        } else {
            int lastGroup = -1;
            Buffer buffer = null;
            for (int p = 0; p < positionCount; p++) {
                int valuePosition = positionOffset + p;
                long timestamp = timestampVector.getLong(valuePosition);
                int groupId = groups.getInt(p);
                if (lastGroup != groupId) {
                    buffer = getBuffer(groupId, positionCount - p, timestamp);
                    lastGroup = groupId;
                }
                buffer.appendOneValue(timestamp, valueBlock.getDouble(valuePosition));
            }
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groups, Page page) {
        oldRate.addIntermediateInput(positionOffset, groups, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groups, Page page) {
        oldRate.addIntermediateInput(positionOffset, groups, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groups, Page page) {
        oldRate.addIntermediateInput(positionOffset, groups, page);
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        oldRate.selectedMayContainUnseenGroups(seenGroupIds);
    }

    @Override
    public void evaluateIntermediate(Block[] blocks, int offset, IntVector selected) {
        for (int i = 0; i < selected.getPositionCount(); i++) {
            int groupId = selected.getInt(i);
            Buffer buffer = buffers.getAndSet(groupId, null);
            if (buffer != null) {
                try (buffer) {
                    processBuffer(groupId, buffer);
                }
            }
        }
        oldRate.evaluateIntermediate(blocks, offset, selected);
    }

    @Override
    public void evaluateFinal(Block[] blocks, int offset, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        oldRate.evaluateFinal(blocks, offset, selected, ctx);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getClass().getSimpleName()).append("[");
        sb.append("channels=").append(channels);
        sb.append("]");
        return sb.toString();
    }

    @Override
    public void close() {
        for (long i = 0; i < buffers.size(); i++) {
            Buffer buffer = buffers.get(i);
            if (buffer != null) {
                buffer.close();
            }
        }
        buffers.close();
        Releasables.close(oldRate);
    }

    void processBuffer(int groupId, Buffer buffer) {
        class Slice {
            int start;
            long timestamp;
            final int end;

            Slice(int start, int end) {
                this.start = start;
                this.end = end;
                this.timestamp = buffer.timestamps.get(start);
            }

            boolean exhausted() {
                return start >= end;
            }

            int next() {
                int index = start++;
                if (start < end) {
                    timestamp = buffer.timestamps.get(start);
                }
                return index;
            }
        }

        PriorityQueue<Slice> pq = new PriorityQueue<>(buffer.sliceOffsets.length + 1) {
            @Override
            protected boolean lessThan(Slice a, Slice b) {
                return a.timestamp > b.timestamp; // want the latest timestamp first
            }
        };
        {
            int startOffset = 0;
            for (int sliceOffset : buffer.sliceOffsets) {
                pq.add(new Slice(startOffset, sliceOffset));
                startOffset = sliceOffset;
            }
            pq.add(new Slice(startOffset, buffer.totalCount));
        }
        while (pq.size() > 0) {
            Slice top = pq.top();
            long timestamp = top.timestamp;
            int nextPosition = top.next();
            if (top.exhausted()) {
                pq.pop();
            } else {
                pq.updateTop();
            }
            OldRateDoubleAggregator.combine(oldState, groupId, buffer.values.get(nextPosition), timestamp);
        }
    }

    private Buffer getBuffer(int groupId, int extraSize, long firstTimestamp) {
        buffers = driverContext.bigArrays().grow(buffers, groupId + 1);
        Buffer state = buffers.get(groupId);
        if (state == null) {
            state = new Buffer(driverContext.bigArrays(), extraSize);
            buffers.set(groupId, state);
        } else {
            state.ensureCapacity(driverContext.bigArrays(), extraSize, firstTimestamp);
        }
        return state;
    }

    static class Buffer implements Releasable {
        private LongArray timestamps;
        private DoubleArray values;
        private int totalCount;
        int[] sliceOffsets;
        private static final int[] EMPTY_SLICES = new int[0];

        Buffer(BigArrays bigArrays, int initialSize) {
            this.timestamps = bigArrays.newLongArray(initialSize, false);
            this.values = bigArrays.newDoubleArray(initialSize, false);
            this.sliceOffsets = EMPTY_SLICES;
        }

        void appendOneValue(long timestamp, double value) {
            timestamps.set(totalCount, timestamp);
            values.set(totalCount, value);
            totalCount++;
        }

        void ensureCapacity(BigArrays bigArrays, int count, long firstTimestamp) {
            int newSize = totalCount + count;
            timestamps = bigArrays.grow(timestamps, newSize);
            values = bigArrays.grow(values, newSize);
            if (totalCount > 0 && firstTimestamp > timestamps.get(totalCount - 1)) {
                sliceOffsets = ArrayUtil.growExact(sliceOffsets, sliceOffsets.length + 1);
                sliceOffsets[sliceOffsets.length - 1] = totalCount;
            }
        }

        @Override
        public void close() {
            timestamps.close();
            values.close();
        }
    }

}
