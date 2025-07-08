from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime, timedelta
import logging

log = logging.getLogger(__name__)

def process_completed_challenges(**kwargs):
    """
    Xử lý các thử thách đã hoàn thành, cộng điểm cho thành viên
    và đánh dấu thử thách là đã xử lý.
    """
    hook = MySqlHook(mysql_conn_id='QUANG') # Đảm bảo conn_id này tồn tại trong Airflow
    conn = None
    try:
        conn = hook.get_conn()
        cur = conn.cursor()

        # Bắt đầu một transaction
        conn.begin()

        # 1. Lấy tất cả các thử thách đã hoàn thành nhưng chưa được xử lý
        get_challenges_query = """
        SELECT
            mc.member_challenge_id,
            mc.community_member_id,
            pc.points_reward
        FROM member_challenges mc
        JOIN post_challenges pc ON mc.post_challenge_id = pc.post_challenge_id
        WHERE
            -- Điều kiện hoàn thành: tham gia sự kiện HOẶC bình luận bài viết
            (
                (pc.type = 'event' AND mc.joined = TRUE) OR
                (pc.type = 'comment' AND mc.commented = TRUE)
            )
            -- Và chưa được xử lý
            AND mc.is_processed = FALSE;
        """
        cur.execute(get_challenges_query)
        completed_challenges = cur.fetchall()

        if not completed_challenges:
            log.info("Không có thử thách nào cần xử lý.")
            cur.close()
            conn.close()
            return

        log.info(f"Tìm thấy {len(completed_challenges)} thử thách đã hoàn thành cần xử lý.")

        # 2. Vòng lặp qua các thử thách để cập nhật điểm và trạng thái
        for challenge in completed_challenges:
            member_challenge_id, community_member_id, points_reward = challenge

            # 2.1. Cộng điểm cho thành viên
            update_points_query = """
            UPDATE community_members
            SET
                total_points = total_points + %s,
                updated_at = NOW()
            WHERE community_member_id = %s;
            """
            cur.execute(update_points_query, (points_reward, community_member_id))

            # 2.2. Đánh dấu thử thách là đã xử lý
            mark_processed_query = """
            UPDATE member_challenges
            SET is_processed = TRUE
            WHERE member_challenge_id = %s;
            """
            cur.execute(mark_processed_query, (member_challenge_id,))

        # Commit transaction sau khi tất cả các cập nhật thành công
        conn.commit()
        log.info(f"Đã xử lý thành công và cộng điểm cho {len(completed_challenges)} thử thách.")

    except Exception as e:
        log.error("Đã xảy ra lỗi trong quá trình xử lý thử thách:", exc_info=True)
        # Rollback nếu có lỗi
        if conn:
            conn.rollback()
    finally:
        # Đảm bảo đóng kết nối
        if cur:
            cur.close()
        if conn:
            conn.close()


with DAG(
    dag_id='member_challenges_points_etl',
    start_date=datetime(2024, 1, 1),
    # Chạy mỗi 15 phút
    schedule_interval="*/15 * * * *",
    catchup=False,
    tags=['community', 'points'],
    doc_md="""
    ### DAG Xử lý Điểm Thử thách Thành viên
    - **Tần suất**: 15 phút một lần.
    - **Mục đích**:
        1. Tìm các thử thách (event, comment) mà thành viên đã hoàn thành nhưng chưa được cộng điểm.
        2. Cộng điểm thưởng (`points_reward`) vào `total_points` của thành viên.
        3. Đánh dấu các thử thách này là đã xử lý (`is_processed` = TRUE) để không bị xử lý lại.
    - **Lưu ý**: Cần thêm cột `is_processed` (BOOLEAN) vào bảng `member_challenges`.
    """
) as dag:
    process_challenges_task = PythonOperator(
        task_id='process_completed_challenges',
        python_callable=process_completed_challenges,
    )
    