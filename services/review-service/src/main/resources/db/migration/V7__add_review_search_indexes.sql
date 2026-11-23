CREATE INDEX idx_review_product_created_id ON review (product_id, created_at, id);

CREATE INDEX idx_review_product_rating_id ON review (product_id, star_rate, id);

CREATE INDEX idx_review_pet_review_id ON review_pet (review_id);
