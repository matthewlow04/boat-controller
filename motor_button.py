from gpiozero import Button, Motor

SPEED = 0.5  # PWM duty cycle, from 0.0 to 1.0


def main():
    # Left motor: physical pins 11 and 13. Right motor: pins 15 and 16.
    with (
        Motor(forward=17, backward=27) as left,
        Motor(forward=22, backward=23) as right,
        # Button between physical pin 18 (GPIO24) and pin 20 (GND).
        Button(24, pull_up=True, bounce_time=0.03) as button,
    ):
        print("Hold the button to run. Release to stop. Ctrl+C to quit.")
        try:
            button.wait_for_release()  # Require a fresh press after startup.
            while True:
                button.wait_for_press()
                left.forward(SPEED)
                right.forward(SPEED)
                button.wait_for_release()
                left.stop()
                right.stop()
        finally:
            left.stop()
            right.stop()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
