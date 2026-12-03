package publish

import "errors"

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return "outbox: permanent: " + e.err.Error()
}

func (e *permanentError) Unwrap() error { return e.err }

// Permanent 标记重试也不会成功的失败：超大小限制、非法记录、鉴权失败、目标不存在。
//
// 返回的错误实现 Unwrap()，errors.Is/As 仍能取到原始错误。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent 判断错误是否被 Permanent 包装。
func IsPermanent(err error) bool {
	if err == nil {
		return false
	}
	var pe *permanentError
	return errors.As(err, &pe)
}
