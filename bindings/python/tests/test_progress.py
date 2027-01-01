import threading

import pytest

import formualizer as fz


def chain_workbook(rows=2000):
    wb = fz.Workbook()
    sheet = wb.sheet("S")
    sheet.set_value(1, 1, 1)
    for row in range(2, rows + 1):
        sheet.set_formula(row, 1, f"=A{row - 1}+1")
    return wb


def test_progress_is_monotonic_and_ends_at_total():
    wb = chain_workbook()
    calls = []
    wb.evaluate_all_with_progress(progress=lambda done, total: calls.append((done, total)))
    assert len(calls) >= 2
    assert calls[-1][0] == calls[-1][1]
    assert all(
        a[0] <= b[0] and a[1] <= b[1] for a, b in zip(calls, calls[1:], strict=False)
    )
    assert all(done <= total for done, total in calls)


def test_no_progress_argument_changes_nothing():
    wb = chain_workbook()
    wb.evaluate_all()
    assert wb.get_value("S", 2000, 1) == 2000.0


def test_a_raising_callback_finishes_then_raises_the_first_error():
    wb = chain_workbook()

    def boom(done, total):
        raise ValueError("host raised")

    with pytest.raises(ValueError, match="host raised"):
        wb.evaluate_all_with_progress(progress=boom)
    assert wb.get_value("S", 2000, 1) == 2000.0
    wb.evaluate_all()


def test_the_callback_cannot_use_the_workbook():
    wb = chain_workbook()
    seen = []

    def reenter(done, total):
        try:
            wb.evaluate_all()
        except RuntimeError as error:
            seen.append(str(error))

    wb.evaluate_all_with_progress(progress=reenter)
    assert seen
    assert "from inside one of its own" in seen[0]


def test_the_callback_runs_on_the_calling_thread_with_the_pool_on():
    eval_config = fz.EvaluationConfig()
    eval_config.enable_parallel = True
    wb = fz.Workbook(config=fz.WorkbookConfig(eval_config=eval_config))
    sheet = wb.sheet("S")
    for row in range(1, 3001):
        sheet.set_value(row, 1, row)
        sheet.set_formula(row, 2, f"=A{row}*2")
    threads = set()
    wb.evaluate_all_with_progress(progress=lambda done, total: threads.add(threading.get_ident()))
    assert threads
    assert threads <= {threading.get_ident()}
