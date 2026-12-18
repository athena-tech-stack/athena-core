export function getSeatLimitInviteMessage(maxSeats: number): string {
  return `Seat limit reached (${maxSeats}). Increase the deployment or team limit to invite more members.`
}
