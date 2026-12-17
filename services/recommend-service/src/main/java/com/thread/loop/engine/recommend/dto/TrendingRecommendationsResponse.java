package com.thread.loop.engine.recommend.dto;

import java.util.List;

public record TrendingRecommendationsResponse(
        int count,
        List<TrendingItem> items
    ) {}