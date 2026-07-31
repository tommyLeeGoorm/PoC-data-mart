INSERT INTO mart.fact_enrollment (id, user_id, course_id, progress, enrolled_at, last_update_date)
SELECT id, user_id, course_id, progress, enrolled_at, last_update_date
FROM staging.raw_enrollments
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    course_id = EXCLUDED.course_id,
    progress = EXCLUDED.progress,
    enrolled_at = EXCLUDED.enrolled_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_enrollment.last_update_date < EXCLUDED.last_update_date;
