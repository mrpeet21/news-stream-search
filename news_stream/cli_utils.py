import sys


def run(main):
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130)
    except Exception as error:
        print(f'Ошибка: {error}', file=sys.stderr)
        raise SystemExit(1)
