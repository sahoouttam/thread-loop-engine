package com.thread.loop.engine.recommend.service;

import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import com.thread.loop.engine.recommend.dto.TrendingItem;
import com.thread.loop.engine.recommend.reader.TrendingReader;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class RecommendationService {

    private final TrendingReader trendingReader;

    @Value("${app.recommend.max-limit}")
    private int maxLimit;

    public RecommendationService(TrendingReader trendingReader) {
        this.trendingReader = trendingReader;
    }

    public List<TrendingItem> getTrendingRecommendations(int limit) {
        int bounded = Math.max(1, Math.min(limit, maxLimit));
        try {
            return trendingReader.readTrending(bounded);
        } catch (DataAccessException ex) {
            log.warn("Trending read failed, returning empty result", ex);
            return List.of();
        }
    }
}