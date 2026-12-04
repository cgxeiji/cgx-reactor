#include <cgx/reactor.hpp>
#include <mock_clock.hpp>

#include <gtest/gtest.h>

namespace {

namespace cr = cgx::reactor;

using namespace std::chrono_literals;

// -----------------------------------------------------------------------
// A driver whose reserved task triggers its own scratchpad task from
// inside its body — the nested-trigger pattern — and then keeps awaiting.
//
// The nested trigger must leave the caller's engine context intact, or
// the caller's next suspension finds no registrar and terminates.
// -----------------------------------------------------------------------

class nested_driver {
    cr::engine* eng_ = nullptr;

    bool armed_ = false;
    bool scratchpad_running_ = false;
    cr::error trigger_error_ = cr::error::ok;

    int outer_resumes_ = 0;       // outer loop wake-ups after its await
    int scratchpad_runs_ = 0;     // starts of the scratchpad body
    int scratchpad_frames_ = 0;   // scratchpad loop iterations

public:
    void attach(cr::engine& eng) noexcept { eng_ = &eng; }

    /// Arm the outer task to trigger the scratchpad on its next wake-up.
    void arm() noexcept {
        armed_ = true;
        scratchpad_running_ = true;
    }

    /// Ask the scratchpad loop to return at its next wake-up.
    void stop_scratchpad() noexcept { scratchpad_running_ = false; }

    cr::error trigger_error() const noexcept { return trigger_error_; }
    int outer_resumes() const noexcept { return outer_resumes_; }
    int scratchpad_runs() const noexcept { return scratchpad_runs_; }
    int scratchpad_frames() const noexcept { return scratchpad_frames_; }

    cr::task outer_loop() {
        while (true) {
            co_await cr::delay_quantized<cr::test::mock_clock>(20ms);
            ++outer_resumes_;
            if (armed_) {
                armed_ = false;
                auto h = eng_->trigger(
                    cr::task_uid_v<&nested_driver::scratchpad_loop>);
                trigger_error_ = h.error();
            }
        }
    }

    cr::task scratchpad_loop() {
        ++scratchpad_runs_;
        while (scratchpad_running_) {
            ++scratchpad_frames_;
            co_await cr::delay_quantized<cr::test::mock_clock>(50ms);
        }
        co_return;
    }

    using reactor_tasks = cr::task_list<
        &nested_driver::outer_loop,                    // reserved
        cr::scratch_v<&nested_driver::scratchpad_loop> // scratchpad
    >;
};

void run_ticks(cr::engine& eng, int ms) {
    for (int i = 0; i < ms; ++i) {
        cr::test::mock_clock::advance(1ms);
        eng.tick();
    }
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

TEST(NestedTriggerTest, OuterTaskKeepsEngineContextAfterNestedTrigger) {
    cr::test::mock_clock::set(std::chrono::steady_clock::time_point{});

    nested_driver drv;
    auto eng = cr::make_engine<cr::default_config, cr::test::mock_clock>(
        cr::register_instance(drv));
    drv.attach(eng);
    drv.arm();

    auto h = eng.template trigger<&nested_driver::outer_loop>();
    ASSERT_EQ(h.error(), cr::error::ok);

    run_ticks(eng, 500);

    EXPECT_EQ(drv.trigger_error(), cr::error::ok);
    EXPECT_EQ(drv.scratchpad_runs(), 1u);
    EXPECT_GE(drv.scratchpad_frames(), 5);
    // Both tasks keep running after the nested trigger.
    EXPECT_GE(drv.outer_resumes(), 10);
    EXPECT_FALSE(eng.pool_exhausted());
}

TEST(NestedTriggerTest, ScratchpadRestartsAfterNestedCoReturn) {
    cr::test::mock_clock::set(std::chrono::steady_clock::time_point{});

    nested_driver drv;
    auto eng = cr::make_engine<cr::default_config, cr::test::mock_clock>(
        cr::register_instance(drv));
    drv.attach(eng);
    drv.arm();

    auto h = eng.template trigger<&nested_driver::outer_loop>();
    ASSERT_EQ(h.error(), cr::error::ok);

    run_ticks(eng, 200);
    ASSERT_EQ(drv.scratchpad_runs(), 1u);
    int frames_before_stop = drv.scratchpad_frames();
    ASSERT_GT(frames_before_stop, 0);

    // Let the scratchpad loop return; the pool block is reclaimed.
    drv.stop_scratchpad();
    int outer_before_restart = drv.outer_resumes();
    run_ticks(eng, 100);
    EXPECT_EQ(drv.scratchpad_runs(), 1u);
    EXPECT_GT(drv.outer_resumes(), outer_before_restart);

    // Second nested trigger restarts the same scratchpad slot.
    drv.arm();
    run_ticks(eng, 300);

    EXPECT_EQ(drv.trigger_error(), cr::error::ok);
    EXPECT_EQ(drv.scratchpad_runs(), 2u);
    EXPECT_GT(drv.scratchpad_frames(), frames_before_stop);
    EXPECT_FALSE(eng.pool_exhausted());
}

}  // anonymous namespace
