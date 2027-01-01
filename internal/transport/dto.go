package transport

type CreateUserRequest struct {
	Email string `json:"email"`
}
type CreateUserResponse struct {
	ID int `json:"id"`
}
type ErrorResponse struct {
	Message string `json:"error"`
}
type CreateTaskRequest struct {
	Email string `json:"email"`
}
type CreateTaskResponse struct {
	ID int `json:"id"`
}
