"""Run the isolated historical alert board with the shared browser harness."""
from alert_board_browser import run_board_test


if __name__ == "__main__":
    run_board_test(matrix=False)
