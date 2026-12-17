class PublishError(RuntimeError):
    pass


class PublishTimeout(PublishError, TimeoutError):
    pass


class PublishNotConfirmed(PublishError):
    pass


class UnroutableMessage(PublishError):
    pass
