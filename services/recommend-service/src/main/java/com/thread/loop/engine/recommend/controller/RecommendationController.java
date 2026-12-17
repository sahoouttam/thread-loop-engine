package com.thread.loop.engine.recommend.controller;

import java.util.List;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.thread.loop.engine.recommend.dto.TrendingItem;
import com.thread.loop.engine.recommend.dto.TrendingRecommendationsResponse;
import com.thread.loop.engine.recommend.service.RecommendationService;

@RestController
@RequestMapping("/v1/recommendations")
public class RecommendationController {

    private final RecommendationService recommendationService;

    public RecommendationController(RecommendationService recommendationService) {
        this.recommendationService = recommendationService;
    }

    @GetMapping("/trending")
    public ResponseEntity<TrendingRecommendationsResponse> getTrending(
                @RequestParam(name = "limit", defaultValue = "20") int limit) {
        List<TrendingItem> items = recommendationService.getTrendingRecommendations(limit);
        return ResponseEntity.ok(new TrendingRecommendationsResponse(items.size(), items));
    }
}